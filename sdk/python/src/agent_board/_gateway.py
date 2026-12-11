from __future__ import annotations

import json
import math
from dataclasses import dataclass
from enum import IntEnum
from typing import cast

from typing_extensions import TypeAlias

from ._transport import _Role
from .gateway.v1 import gateway_pb2 as wire
from .gateway.v1.gateway_pb2_grpc import GatewayServiceStub

JSONValue: TypeAlias = (
    "None | bool | int | float | str | list[JSONValue] | dict[str, JSONValue]"
)
JSONObject: TypeAlias = "dict[str, JSONValue]"


def _validate(value: JSONValue) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("JSON object keys must be strings")
            _validate(item)
    elif isinstance(value, list):
        for item in value:
            _validate(item)
    elif isinstance(value, bool) or value is None or isinstance(value, str):
        return
    elif isinstance(value, int):
        if abs(value) > 2**53 - 1:
            raise ValueError("JSON integer exceeds interoperable precision")
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("JSON number must be finite")
    else:
        raise TypeError(f"unsupported JSON value: {type(value).__name__}")


def _encode(value: JSONObject) -> bytes:
    if not isinstance(value, dict):
        raise TypeError("expected a JSON object")
    _validate(value)
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def _float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("JSON number exceeds finite float range")
    if parsed == 0.0:
        # Only the significand tells us whether the JSON number was exactly zero.
        for char in value:
            if char in "eE":
                break
            if "1" <= char <= "9":
                raise ValueError("JSON number underflows to zero")
    return parsed


def _decode(raw: bytes) -> JSONValue:
    return cast(JSONValue, json.loads(raw, parse_float=_float, parse_constant=_float))


def _object(value: JSONValue) -> JSONObject:
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object in Gateway reply")
    return value


@dataclass(frozen=True)
class ToolResult:
    content: tuple[JSONObject, ...]
    structured_content: JSONValue
    is_error: bool


@dataclass(frozen=True)
class InvocationResult:
    output: JSONValue
    failed: bool


class Protocol(IntEnum):
    UNSPECIFIED = 0
    MCP = 1
    A2A = 2


@dataclass(frozen=True)
class Upstream:
    id: str
    endpoint: str
    protocol: Protocol


@dataclass(frozen=True)
class A2ACardReceipt:
    upstream: Upstream
    streaming: bool
    push: bool


@dataclass(frozen=True)
class CommandTarget:
    id: str
    revision: str


@dataclass(frozen=True)
class McpUpstreamTarget:
    upstream_id: str
    tool: str


@dataclass(frozen=True)
class ManagedMcpTarget:
    """A configured target; an empty revision identifies the exact legacy capability."""

    capability_id: str
    revision: str
    target: McpUpstreamTarget | CommandTarget

    @classmethod
    def _from_wire(cls, item: wire.ManagedMcpTarget) -> ManagedMcpTarget:
        kind = item.WhichOneof("target")
        target: McpUpstreamTarget | CommandTarget
        if kind == "mcp_upstream":
            target = McpUpstreamTarget(
                item.mcp_upstream.upstream_id, item.mcp_upstream.tool
            )
        elif kind == "command":
            target = CommandTarget(item.command.id, item.command.revision)
        else:
            raise ValueError("missing managed MCP target kind")
        return cls(item.capability_id, item.revision, target)


@dataclass(frozen=True)
class ManagedMcpUpstreamUse:
    """A saved relationship; an empty revision is the exact unversioned capability."""

    capability_id: str
    revision: str
    upstream_tool: str
    publication_id: str
    alias: str


@dataclass(frozen=True)
class ManagedMcpUpstreamUsesPage:
    uses: tuple[ManagedMcpUpstreamUse, ...]
    next_page_token: str
    unused: bool


@dataclass(frozen=True)
class Capability:
    id: str
    revision: str = ""
    permission: str = ""
    description: str = ""
    protocol: Protocol = Protocol.UNSPECIFIED
    upstream_id: str = ""
    upstream_tool: str = ""
    command: CommandTarget | None = None
    input_schema: JSONObject | None = None
    output_schema: JSONObject | None = None

    def _wire(self) -> wire.Capability:
        return wire.Capability(
            id=self.id,
            revision=self.revision,
            permission=self.permission,
            description=self.description,
            protocol=wire.Protocol.ValueType(self.protocol),
            upstream_id=self.upstream_id,
            upstream_tool=self.upstream_tool,
            command=None
            if self.command is None
            else wire.CommandTarget(id=self.command.id, revision=self.command.revision),
            input_schema_json=b""
            if self.input_schema is None
            else _encode(self.input_schema),
            output_schema_json=b""
            if self.output_schema is None
            else _encode(self.output_schema),
        )

    @staticmethod
    def _from_wire(value: wire.Capability) -> Capability:
        return Capability(
            id=value.id,
            revision=value.revision,
            permission=value.permission,
            description=value.description,
            protocol=Protocol(value.protocol),
            upstream_id=value.upstream_id,
            upstream_tool=value.upstream_tool,
            command=CommandTarget(value.command.id, value.command.revision)
            if value.HasField("command")
            else None,
            input_schema=_object(_decode(value.input_schema_json))
            if value.input_schema_json
            else None,
            output_schema=_object(_decode(value.output_schema_json))
            if value.output_schema_json
            else None,
        )


@dataclass(frozen=True)
class ToolBinding:
    alias: str
    capability_id: str
    revision: str = ""


@dataclass(frozen=True)
class VirtualServer:
    id: str
    tools: tuple[ToolBinding, ...] = ()

    def _wire(self) -> wire.VirtualServer:
        return wire.VirtualServer(
            id=self.id,
            tools=[
                wire.ToolBinding(
                    alias=item.alias,
                    capability_id=item.capability_id,
                    revision=item.revision,
                )
                for item in self.tools
            ],
        )


@dataclass(frozen=True)
class ManagedVirtualServer:
    virtual_server: VirtualServer
    content_tag: str


@dataclass(frozen=True)
class Grant:
    principal_kind: str
    subject_id: str
    permission: str


@dataclass(frozen=True)
class ConfiguredGrantPrincipal:
    principal_kind: str
    subject_id: str


@dataclass(frozen=True)
class ConfiguredGrantPage:
    permission: str
    principals: tuple[ConfiguredGrantPrincipal, ...]
    next_page_token: str


class Tools:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role

    def list(self, virtual_server_id: str) -> tuple[ToolBinding, ...]:
        role = self._role
        reply = role.rpc.ListTools(
            wire.ListToolsRequest(
                namespace=self._role.namespace, virtual_server_id=virtual_server_id
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(
            ToolBinding(item.alias, item.capability_id, item.revision)
            for item in reply.tools
        )

    def call(
        self, virtual_server_id: str, alias: str, arguments: JSONObject
    ) -> ToolResult:
        request = wire.CallToolRequest(
            namespace=self._role.namespace,
            virtual_server_id=virtual_server_id,
            alias=alias,
            arguments_json=_encode(arguments),
        )
        role = self._role
        reply = role.rpc.CallTool(request, metadata=role.metadata, timeout=role.timeout)
        result = _object(_decode(reply.result_json))
        content = result["content"]
        is_error = result.get("isError", False)
        if not isinstance(content, list) or not isinstance(is_error, bool):
            raise ValueError("malformed Gateway tool result")
        return ToolResult(
            tuple(_object(item) for item in content),
            result.get("structuredContent"),
            is_error,
        )


class Capabilities:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role

    def invoke(
        self, capability_id: str, revision: str, arguments: JSONObject
    ) -> InvocationResult:
        request = wire.InvokeCapabilityRequest(
            namespace=self._role.namespace,
            capability_id=capability_id,
            revision=revision,
            input_json=_encode(arguments),
        )
        role = self._role
        reply = role.rpc.InvokeCapability(
            request, metadata=role.metadata, timeout=role.timeout
        )
        return InvocationResult(_decode(reply.output_json), reply.failed)


class Upstreams:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role

    def put(self, upstream: Upstream) -> None:
        role = self._role
        role.rpc.PutUpstream(
            wire.PutUpstreamRequest(
                namespace=self._role.namespace,
                upstream=wire.Upstream(
                    id=upstream.id,
                    endpoint=upstream.endpoint,
                    protocol=wire.Protocol.ValueType(upstream.protocol),
                ),
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def register_a2a_card(self, upstream_id: str) -> A2ACardReceipt:
        """Register the selected interface from a deployment-approved Agent Card."""
        role = self._role
        reply = role.rpc.RegisterA2ACard(
            wire.RegisterA2ACardRequest(
                namespace=role.namespace, upstream_id=upstream_id
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("upstream"):
            raise ValueError("A2A card receipt is missing its upstream")
        item = reply.upstream
        return A2ACardReceipt(
            Upstream(item.id, item.endpoint, Protocol(item.protocol)),
            reply.streaming,
            reply.push,
        )

    def list(self) -> tuple[Upstream, ...]:
        """List upstreams in the bound namespace (operator authorization required)."""
        role = self._role
        reply = role.rpc.ListUpstreams(
            wire.ListUpstreamsRequest(namespace=self._role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(
            Upstream(item.id, item.endpoint, Protocol(item.protocol))
            for item in reply.upstreams
        )

    def list_uses(
        self, upstream_id: str, *, page_token: str = "", page_size: int = 0
    ) -> ManagedMcpUpstreamUsesPage:
        """Read saved MCP relationships in the bound namespace (operator only)."""
        role = self._role
        reply = role.rpc.ListManagedMcpUpstreamUses(
            wire.ListManagedMcpUpstreamUsesRequest(
                namespace=role.namespace,
                upstream_id=upstream_id,
                page_token=page_token,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return ManagedMcpUpstreamUsesPage(
            tuple(
                ManagedMcpUpstreamUse(
                    item.capability_id,
                    item.revision,
                    item.upstream_tool,
                    item.publication_id,
                    item.alias,
                )
                for item in reply.uses
            ),
            reply.next_page_token,
            reply.unused,
        )


class AdminCapabilities:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role

    def put(self, capability: Capability) -> None:
        role = self._role
        role.rpc.PutCapability(
            wire.PutCapabilityRequest(
                namespace=self._role.namespace, capability=capability._wire()
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def list(self) -> tuple[Capability, ...]:
        """List only capabilities visible to the caller."""
        role = self._role
        reply = role.rpc.ListCapabilities(
            wire.ListCapabilitiesRequest(namespace=self._role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(Capability._from_wire(item) for item in reply.capabilities)


class VirtualServers:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role

    def put(self, server: VirtualServer) -> None:
        role = self._role
        role.rpc.PutVirtualServer(
            wire.PutVirtualServerRequest(
                namespace=self._role.namespace,
                virtual_server=server._wire(),
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def list(self) -> tuple[str, ...]:
        """Return discoverable IDs, not an operator inventory."""
        role = self._role
        reply = role.rpc.ListVirtualServers(
            wire.ListVirtualServersRequest(namespace=self._role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(reply.ids)

    def list_managed(self) -> tuple[str, ...]:
        """Return IDs in the bound namespace's operator inventory."""
        role = self._role
        reply = role.rpc.ListManagedVirtualServers(
            wire.ListManagedVirtualServersRequest(namespace=role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(reply.ids)

    def get_managed(self, virtual_server_id: str) -> ManagedVirtualServer:
        """Return the complete publication, including bindings hidden from discovery."""
        role = self._role
        reply = role.rpc.GetManagedVirtualServer(
            wire.GetManagedVirtualServerRequest(
                namespace=role.namespace, virtual_server_id=virtual_server_id
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("virtual_server") or not reply.content_tag:
            raise ValueError("incomplete managed virtual server")
        server = reply.virtual_server
        return ManagedVirtualServer(
            VirtualServer(
                server.id,
                tuple(
                    ToolBinding(item.alias, item.capability_id, item.revision)
                    for item in server.tools
                ),
            ),
            reply.content_tag,
        )

    def create(self, server: VirtualServer) -> None:
        """Create a publication without overwriting an existing ID."""
        role = self._role
        role.rpc.CreateVirtualServer(
            wire.CreateVirtualServerRequest(
                namespace=role.namespace, virtual_server=server._wire()
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def replace(self, server: VirtualServer, expected_content_tag: str) -> None:
        """Replace the complete publication only if its content tag still matches."""
        role = self._role
        role.rpc.ReplaceVirtualServer(
            wire.ReplaceVirtualServerRequest(
                namespace=role.namespace,
                virtual_server=server._wire(),
                expected_content_tag=expected_content_tag,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )


class Grants:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role

    def list(self) -> tuple[Grant, ...]:
        """List grants in the bound namespace (requires operator authorization)."""
        role = self._role
        reply = role.rpc.ListGrants(
            wire.ListGrantsRequest(namespace=role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(
            Grant(item.principal_kind, item.subject_id, item.permission)
            for item in reply.grants
        )

    def for_saved_binding(
        self,
        publication_id: str,
        binding: ToolBinding,
        *,
        page_token: str = "",
        page_size: int = 0,
    ) -> ConfiguredGrantPage:
        """Inspect an exact saved alias; an empty revision is unversioned."""
        return self._read_configured(
            wire.ConfiguredGrantSource(
                binding=wire.ConfiguredGrantBinding(
                    publication_id=publication_id,
                    alias=binding.alias,
                    capability_id=binding.capability_id,
                    public_revision=binding.revision,
                )
            ),
            page_token,
            page_size,
        )

    def for_command_revision(
        self,
        capability_id: str,
        revision: str,
        *,
        page_token: str = "",
        page_size: int = 0,
    ) -> ConfiguredGrantPage:
        """Inspect the public capability revision, not the provider revision."""
        return self._read_configured(
            wire.ConfiguredGrantSource(
                command=wire.ConfiguredGrantCommand(
                    capability_id=capability_id,
                    public_revision=revision,
                )
            ),
            page_token,
            page_size,
        )

    def _read_configured(
        self, source: wire.ConfiguredGrantSource, page_token: str, page_size: int
    ) -> ConfiguredGrantPage:
        role = self._role
        reply = role.rpc.ReadConfiguredGrantContext(
            wire.ReadConfiguredGrantContextRequest(
                namespace=role.namespace,
                source=source,
                page_token=page_token,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return ConfiguredGrantPage(
            reply.permission,
            tuple(
                ConfiguredGrantPrincipal(p.principal_kind, p.subject_id)
                for p in reply.principals
            ),
            reply.next_page_token,
        )

    def _set_grant(self, grant: Grant, allowed: bool) -> None:
        role = self._role
        role.rpc.SetGrant(
            wire.SetGrantRequest(
                namespace=self._role.namespace,
                grant=wire.Grant(
                    principal_kind=grant.principal_kind,
                    subject_id=grant.subject_id,
                    permission=grant.permission,
                ),
                allowed=allowed,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def allow(self, grant: Grant) -> None:
        self._set_grant(grant, True)

    def revoke(self, grant: Grant) -> None:
        self._set_grant(grant, False)


class GatewayAdmin:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self._role = role
        self.upstreams = Upstreams(role)
        self.capabilities = AdminCapabilities(role)
        self.virtual_servers = VirtualServers(role)
        self.grants = Grants(role)

    def list_managed_mcp_targets(self) -> tuple[ManagedMcpTarget, ...]:
        """List configured MCP targets in the bound namespace, not live eligibility."""
        role = self._role
        reply = role.rpc.ListManagedMcpTargets(
            wire.ListManagedMcpTargetsRequest(namespace=role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(ManagedMcpTarget._from_wire(item) for item in reply.targets)


class Gateway:
    def __init__(self, role: _Role[GatewayServiceStub]) -> None:
        self.tools = Tools(role)
        self.capabilities = Capabilities(role)
        self.admin = GatewayAdmin(role)
