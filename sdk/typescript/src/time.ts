/** Nanosecond-resolution UTC time without rounding the epoch seconds. */
export interface Timestamp {
	readonly seconds: bigint;
	readonly nanos: number;
}
/** Signed seconds and fractional nanoseconds. */
export interface Duration {
	readonly seconds: bigint;
	readonly nanos: number;
}
