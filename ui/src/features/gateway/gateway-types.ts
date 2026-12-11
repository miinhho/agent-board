import type {
  Capability,
  CommandInspection,
  ConfiguredGrantPage,
  Grant,
  ManagedMcpTarget,
  ManagedMcpUpstreamUsesPage,
  ManagedVirtualServer,
  Upstream,
} from "@agent-board/sdk";
import type { ApiFailure, ApiResult } from "../../server/session.server";
import type { A2ARoute } from "./a2a-types";
import type { ConfiguredGrantSource } from "./gateway-input";
import type { PayloadPreview } from "./payload-preview";

export type GatewayFailure = ApiFailure | "route-unconfigured" | "stale-session";
export type GatewayResult<T> = { ok: true; value: T } | { ok: false; reason: GatewayFailure };
export type Invocation = { failed: boolean; output: PayloadPreview };
export type ManagedPublication = ManagedVirtualServer & { targets: ApiResult<ManagedMcpTarget[]> };

export type VisibleRevision = Pick<
  Capability,
  "id" | "revision" | "description" | "command" | "upstreamId" | "upstreamTool"
> & {
  inputSchema?: PayloadPreview;
  outputSchema?: PayloadPreview;
};
export type LiveTool = { name: string; description?: string; inputSchema: PayloadPreview };

export type ConfiguredGrantFailure =
  | ApiFailure
  | "source-changed"
  | "page-changed"
  | "unmapped"
  | "unresolved";
export type ConfiguredGrantResult = ApiResult<ConfiguredGrantPage, ConfiguredGrantFailure>;

type Access = { access: ApiResult<null> };
export type GatewayView = Access &
  (
    | { area: "tools"; tools: ApiResult<VisibleRevision[]> }
    | { area: "mcp"; ids: ApiResult<string[]> }
    | { area: "mcp"; publication: string; tools: GatewayResult<LiveTool[]> }
    | { area: "a2a"; routes: ApiResult<A2ARoute[]> }
    | { area: "blocked"; access: { ok: false; reason: ApiFailure } }
    | { area: "upstreams" | "revisions"; upstreams: Upstream[] }
    | { area: "upstream-uses"; upstream: string; page: ApiResult<ManagedMcpUpstreamUsesPage> }
    | { area: "commands"; targets: ApiResult<ManagedMcpTarget[]> }
    | {
        area: "command";
        capability: string;
        revision: string;
        detail: ApiResult<CommandInspection>;
      }
    | { area: "grants"; grants: ApiResult<Grant[]> }
    | {
        area: "configured-grants";
        source: ConfiguredGrantSource | "invalid";
        page: ConfiguredGrantResult;
      }
    | { area: "publications"; ids: ApiResult<string[]> }
    | { area: "create-publication"; targets: ApiResult<ManagedMcpTarget[]> }
    | { area: "publication"; snapshot: ApiResult<ManagedPublication> }
  );
