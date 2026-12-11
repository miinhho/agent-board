import type { JsonObject } from "@agent-board/sdk";
import { z } from "zod";

const namespace = z.string().min(1).max(63);
const registryId = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/);
const toolName = z.string().regex(/^[A-Za-z0-9_.-]{1,128}$/);
const protocol = z.enum(["mcp", "a2a"]);
const revisionKey = z.union([registryId, z.literal("")]);
const usesPageToken = z.string().max(1200);
const traceOrigin = z.object({
  upstream: registryId,
  pageToken: usesPageToken.optional(),
  capability: registryId,
  revision: revisionKey,
});
const traceFocus = z.object({
  capability: registryId,
  revision: revisionKey,
  publication: registryId,
  alias: toolName,
});

const configuredGrantSource = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("binding"),
    publication: registryId,
    alias: toolName,
    capability: registryId,
    revision: revisionKey,
  }),
  z.object({ kind: z.literal("command"), capability: registryId, revision: registryId }),
  z.object({
    kind: z.literal("a2a"),
    capability: registryId,
    path: z.string().startsWith("/").max(4096),
  }),
]);
export type ConfiguredGrantSource = z.infer<typeof configuredGrantSource>;

export const gatewaySearch = z.object({
  namespace: namespace.optional().catch(undefined),
  area: z
    .enum(["tools", "mcp", "a2a", "upstreams", "revisions", "commands", "grants", "publications"])
    .optional()
    .catch(undefined),
  capability: registryId.optional().catch(undefined),
  revision: registryId.optional().catch(undefined),
  publication: registryId.optional().catch(undefined),
  tool: toolName.optional().catch(undefined),
  a2aPath: z.string().startsWith("/").optional().catch(undefined),
  create: z.literal(true).optional().catch(undefined),
  upstream: z.string().max(128).optional().catch(""),
  usesPageToken: usesPageToken.optional().catch("!"),
  traceOrigin: traceOrigin.optional().catch(undefined),
  traceFocus: traceFocus.optional().catch(undefined),
  grantSource: configuredGrantSource.or(z.literal("invalid")).optional().catch("invalid"),
  grantPageToken: z.string().max(640).optional().catch("!"),
});

export type GatewaySearch = z.infer<typeof gatewaySearch>;
export const gatewayScope = z.object({ namespace });
export const approvedCardInput = gatewayScope.extend({ upstreamId: registryId }).strict();
export const publicationScope = gatewayScope.extend({ publication: registryId });
const publicationEditorScope = gatewayScope.extend({ subject: z.string().min(1) });
export const managedPublicationScope = publicationEditorScope.extend({ publication: registryId });
export const maxJsonLength = 65_536;

export function readJsonObject(text: string): JsonObject | undefined {
  if (text.length > maxJsonLength) return undefined;
  try {
    const value: unknown = JSON.parse(text, (_key: string, item: unknown) => {
      if (
        typeof item === "number" &&
        (!Number.isFinite(item) || (Number.isInteger(item) && !Number.isSafeInteger(item)))
      ) {
        throw new RangeError("Unsupported JSON number");
      }
      return item;
    });
    if (value && typeof value === "object" && !Array.isArray(value)) return value as JsonObject;
  } catch {
    return undefined;
  }
  return undefined;
}

const jsonObject = z.string().transform((text, ctx) => {
  const value = readJsonObject(text);
  if (!value) {
    ctx.addIssue({ code: "custom", message: "Enter a JSON object with supported numbers." });
    return z.NEVER;
  }
  return value;
});
const objectSchema = jsonObject.refine((schema) => schema.type === "object", {
  message: 'Enter a JSON Schema with "type": "object".',
});

export const directCall = gatewayScope.extend({
  capability: registryId,
  revision: registryId,
  argumentsJson: jsonObject,
  expectedSubject: z.string().min(1).max(256).optional(),
});
export const liveCall = publicationScope.extend({ tool: toolName, argumentsJson: jsonObject });

export const upstreamInput = z.object({
  id: registryId,
  protocol,
  endpoint: z.url({ protocol: /^https?$/ }).max(4096),
});

const capabilityBase = z.object({
  id: registryId,
  permission: registryId,
  description: z.string().max(4096),
});
const versioned = capabilityBase.extend({
  revision: registryId,
  inputSchema: objectSchema,
  outputSchema: objectSchema,
});
export const capabilityInput = z.discriminatedUnion("target", [
  versioned.extend({ target: z.literal("mcp"), upstreamId: registryId, upstreamTool: toolName }),
  versioned.extend({
    target: z.literal("command"),
    command: z.object({ id: registryId, revision: registryId }),
  }),
  capabilityBase.extend({ target: z.literal("a2a"), upstreamId: registryId }),
]);

export const grantInput = z.object({
  principalKind: z.enum(["user", "workload"]),
  subjectId: z
    .string()
    .min(1)
    .max(256)
    .refine((value) => value === value.trim()),
  permission: registryId,
});

export const bindingInput = z.object({
  alias: toolName,
  capabilityId: registryId,
  revision: registryId,
});
export const publicationInput = z.object({ id: registryId, tools: z.array(bindingInput) });
export const replacementInput = publicationInput.extend({
  tools: z.array(bindingInput.extend({ revision: z.union([registryId, z.literal("")]) })),
});

export const configureInput = z.discriminatedUnion("operation", [
  gatewayScope.extend({ operation: z.literal("upstream"), upstream: upstreamInput }),
  gatewayScope.extend({ operation: z.literal("capability"), capability: capabilityInput }),
  gatewayScope.extend({ operation: z.literal("grant"), grant: grantInput, allowed: z.boolean() }),
  publicationEditorScope.extend({
    operation: z.literal("create-publication"),
    publication: publicationInput,
  }),
  publicationEditorScope.extend({
    operation: z.literal("replace-publication"),
    publication: replacementInput,
    contentTag: z.string().min(1).max(256),
  }),
]);

export type ConfigChange = z.input<typeof configureInput>;
export type ValidatedChange = z.output<typeof configureInput>;
