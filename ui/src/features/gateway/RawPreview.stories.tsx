import preview from "../../../.storybook/preview";
import { narrowViewport } from "../story-fixtures";
import { RawPreview } from "./gateway-ui";
import { payloadPreview } from "./payload-preview";

const label = "Input schema";
const schema = {
  type: "object",
  properties: { artifact: { type: "string" }, includeProvenance: { type: "boolean" } },
  required: ["artifact"],
};

const meta = preview.meta({
  title: "Gateway/Raw payload preview",
  component: RawPreview,
  args: { label, preview: payloadPreview(schema) },
});

export const Default = meta.story({});

export const TruncatedSchema = meta.story({
  globals: narrowViewport,
  args: {
    preview: payloadPreview({
      ...schema,
      properties: {
        ...schema.properties,
        artifact: {
          type: "string",
          enum: Array.from(
            { length: 450 },
            (_, index) => `audit-2026-release-artifact-attestation-policy-${index + 1}`,
          ),
        },
      },
    }),
  },
  play: async ({ canvas, userEvent }) => {
    await userEvent.click(canvas.getByText(label, { exact: true }));
  },
});
