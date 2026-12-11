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
class CommandTarget:
    id: str
    revision: str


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


def _list_capabilities(role: _Role[GatewayServiceStub]) -> tuple[Capability, ...]:
    reply = role.rpc.ListCapabilities(
        wire.ListCapabilitiesRequest(namespace=role.namespace),
        metadata=role.metadata,
        timeout=role.timeout,
    )
    return tuple(Capability._from_wire(item) for item in reply.capabilities)


def _list_virtual_servers(role: _Role[GatewayServiceStub]) -> tuple[str, ...]:
    reply = role.rpc.ListVirtualServers(
        wire.ListVirtualServersRequest(namespace=role.namespace),
        metadata=role.metadata,
        timeout=role.timeout,
    )
    return tuple(reply.ids)
