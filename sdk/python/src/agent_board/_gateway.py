from __future__ import annotations

from dataclasses import dataclass

from ._gateway_caller import (
    Capabilities,
    Capability,
    CommandTarget,
    Protocol,
    ToolBinding,
    Tools,
    _encode,
    _list_capabilities,
    _list_virtual_servers,
)
from ._transport import _Role
from .gateway.v1 import gateway_pb2 as wire
from .gateway.v1.gateway_pb2_grpc import GatewayServiceStub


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
        command = capability.command
        value = wire.Capability(
            id=capability.id,
            revision=capability.revision,
            permission=capability.permission,
            description=capability.description,
            protocol=wire.Protocol.ValueType(capability.protocol),
            upstream_id=capability.upstream_id,
            upstream_tool=capability.upstream_tool,
            command=None
            if command is None
            else wire.CommandTarget(id=command.id, revision=command.revision),
            input_schema_json=b""
            if capability.input_schema is None
            else _encode(capability.input_schema),
            output_schema_json=b""
            if capability.output_schema is None
            else _encode(capability.output_schema),
        )
        role.rpc.PutCapability(
            wire.PutCapabilityRequest(namespace=role.namespace, capability=value),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def list(self) -> tuple[Capability, ...]:
        """List only capabilities visible to the caller."""
        return _list_capabilities(self._role)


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
        return _list_virtual_servers(self._role)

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
