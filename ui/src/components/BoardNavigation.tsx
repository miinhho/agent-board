import { SideNavItem, SideNavSection } from "@astryxdesign/core/SideNav";
import { colorVars, focusVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { createLink, useRouterState } from "@tanstack/react-router";
import { useState } from "react";
import type { MouseEventHandler } from "react";
import type { GatewaySearch } from "../features/gateway/gateway-input";

const directAreas = {
  "/": { label: "Execution", icon: "clock" },
  "/inbox": { label: "Inbox", icon: "upload" },
  "/sandbox": { label: "Sandbox", icon: "viewColumns" },
} as const;

export type BoardArea = keyof typeof directAreas | "/gateway";
type GatewayWorkspace = NonNullable<GatewaySearch["area"]>;

export const gatewayWorkspaces = {
  tools: { label: "Tool catalog", operator: false },
  mcp: { label: "Live MCP", operator: false },
  a2a: { label: "A2A routes", operator: false },
  upstreams: { label: "Upstreams", operator: true },
  revisions: { label: "Register capability", operator: true },
  commands: { label: "Registered commands", operator: true },
  grants: { label: "Grants", operator: true },
  publications: { label: "Managed MCP publications", operator: true },
} satisfies Record<GatewayWorkspace, { label: string; operator: boolean }>;

const styles = stylex.create({
  activeBranch: {
    boxShadow: `inset ${focusVars["--focus-outline-width"]} 0 ${colorVars["--color-accent"]}`,
  },
});

const Destination = createLink(SideNavItem);
const workspaces = Object.entries(gatewayWorkspaces) as [
  GatewayWorkspace,
  (typeof gatewayWorkspaces)[GatewayWorkspace],
][];

export function BoardNavigation({
  area,
  namespace,
  workspace,
  showOperator,
  onDestination,
}: {
  area: BoardArea;
  namespace: string | null;
  workspace?: GatewayWorkspace;
  showOperator: boolean;
  onDestination?: MouseEventHandler<Element>;
}) {
  const entry = useRouterState({ select: (state) => state.location.state.__TSR_key });
  const [disclosure, setDisclosure] = useState<{ entry: typeof entry; collapsed: boolean }>();
  const activeGateway = area === "/gateway";
  const collapsed =
    disclosure && disclosure.entry === entry ? disclosure.collapsed : !activeGateway;
  const scoped = namespace ? { namespace } : {};

  function direct(to: keyof typeof directAreas) {
    return (
      <Destination
        {...directAreas[to]}
        to={to}
        search={scoped}
        isSelected={area === to}
        preload={false}
        data-board-nav={to}
        onClick={onDestination}
      />
    );
  }

  return (
    <SideNavSection title="Workspaces" isHeaderHidden>
      {direct("/")}
      <SideNavItem
        label="Gateway"
        icon="wrench"
        data-board-nav="gateway"
        xstyle={activeGateway ? styles.activeBranch : undefined}
        collapsible={{
          isCollapsed: collapsed,
          onCollapsedChange: (next) => setDisclosure({ entry, collapsed: next }),
        }}
      >
        {workspaces.map(([child, { label, operator }]) =>
          operator && !showOperator ? null : (
            <Destination
              key={child}
              to="/gateway"
              search={child === "tools" ? scoped : { ...scoped, area: child }}
              label={label}
              isSelected={activeGateway && workspace === child}
              preload={false}
              data-board-nav={child}
              data-board-operator={operator || undefined}
              onClick={onDestination}
            />
          ),
        )}
      </SideNavItem>
      {direct("/inbox")}
      {direct("/sandbox")}
    </SideNavSection>
  );
}
