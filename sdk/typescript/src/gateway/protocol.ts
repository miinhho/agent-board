import * as wire from "../gen/gateway/v1/gateway";

export type Protocol = "mcp" | "a2a" | "unspecified" | "unknown";
export const protocolToWire: Record<Protocol, wire.Protocol> = {
	mcp: wire.Protocol.PROTOCOL_MCP,
	a2a: wire.Protocol.PROTOCOL_A2A,
	unspecified: wire.Protocol.PROTOCOL_UNSPECIFIED,
	unknown: wire.Protocol.UNRECOGNIZED,
};

export function protocolFromWire(value: wire.Protocol): Protocol {
	switch (value) {
		case wire.Protocol.PROTOCOL_MCP:
			return "mcp";
		case wire.Protocol.PROTOCOL_A2A:
			return "a2a";
		case wire.Protocol.PROTOCOL_UNSPECIFIED:
			return "unspecified";
		default:
			return "unknown";
	}
}
