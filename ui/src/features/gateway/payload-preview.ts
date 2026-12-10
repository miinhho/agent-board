const previewLimit = 16_384;

export type PayloadPreview = { text: string; truncated: boolean };

export function payloadPreview(value: unknown): PayloadPreview {
  const raw = JSON.stringify(value);
  if (raw.length <= previewLimit) return { text: raw, truncated: false };
  const end = raw.charCodeAt(previewLimit - 1);
  const cut = end >= 0xd800 && end <= 0xdbff ? previewLimit - 1 : previewLimit;
  return { text: raw.slice(0, cut), truncated: true };
}
