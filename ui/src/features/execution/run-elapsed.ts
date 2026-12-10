import type { Timestamp } from "@agent-board/sdk";

export function runElapsed(created?: Timestamp, finished?: Timestamp): string {
  if (!created || !finished) return "Not recorded";
  const nanos =
    (finished.seconds - created.seconds) * 1_000_000_000n + BigInt(finished.nanos - created.nanos);
  if (nanos < 0n) return "Not recorded";
  if (nanos < 1_000_000_000n) return `${decimalUnits(nanos, 1_000_000n, 6)} ms`;
  return `${decimalUnits(nanos, 1_000_000_000n, 9)} s`;
}

function decimalUnits(nanos: bigint, unit: bigint, precision: number) {
  const fraction = String(nanos % unit)
    .padStart(precision, "0")
    .replace(/0+$/, "");
  return fraction ? `${nanos / unit}.${fraction}` : String(nanos / unit);
}
