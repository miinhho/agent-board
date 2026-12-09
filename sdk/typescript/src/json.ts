import { RpcError, RpcStatus } from "./transport";

/** Numbers are finite IEEE-754 doubles; integers must be safe integers. */
export type JsonValue =
	| null
	| boolean
	| string
	| number
	| JsonObject
	| readonly JsonValue[];
export interface JsonObject {
	readonly [key: string]: JsonValue;
}

function numberInRange(value: number): boolean {
	return (
		Number.isFinite(value) &&
		(!Number.isInteger(value) || Number.isSafeInteger(value))
	);
}

export function isObject(value: JsonValue): value is JsonObject {
	return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function encodeObject(value: JsonObject): Buffer {
	if (!value || !isObject(value)) throw new TypeError("Expected a JSON object");
	let root = true;
	return Buffer.from(
		JSON.stringify(value, (_key, item: unknown) => {
			if (root) {
				root = false;
				if (!item || typeof item !== "object" || Array.isArray(item))
					throw new TypeError("Expected a JSON object");
			}
			if (typeof item === "number" && !numberInRange(item))
				throw new RangeError("JSON number outside the supported range");
			if (
				item === undefined ||
				typeof item === "function" ||
				typeof item === "symbol"
			)
				throw new TypeError("Expected a JSON value");
			return item;
		}),
	);
}

export function decodeJson(data: Buffer): JsonValue {
	try {
		return JSON.parse(
			new TextDecoder("utf-8", { fatal: true }).decode(data),
			(_key, value: unknown, context?: { source?: string }) => {
				if (
					typeof value === "number" &&
					(!numberInRange(value) ||
						(value === 0 &&
							context?.source &&
							/[1-9]/.test(context.source.split(/[eE]/, 1)[0])))
				) {
					throw new RangeError("JSON number outside the supported range");
				}
				return value;
			},
		) as JsonValue;
	} catch (error) {
		throw new RpcError(
			RpcStatus.DATA_LOSS,
			`Invalid JSON response: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
}

export function decodeObject(data: Buffer): JsonObject {
	const value = decodeJson(data);
	if (!isObject(value))
		throw new RpcError(
			RpcStatus.DATA_LOSS,
			"Expected a JSON object in response",
		);
	return value;
}
