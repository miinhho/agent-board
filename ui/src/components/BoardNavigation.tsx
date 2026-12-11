import { SideNavItem, SideNavSection } from "@astryxdesign/core/SideNav";
import { colorVars, focusVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { createLink, useRouterState } from "@tanstack/react-router";
import { useState } from "react";
import type { MouseEventHandler } from "react";
import type { AccessEntryState } from "../features/access/access-return";
import { gatewayWorkspaces, type GatewayWorkspace } from "../features/gateway/gateway-workspaces";

const directAreas = {
  "/": { label: "Execution", icon: "clock" },
  "/inbox": { label: "Inbox", icon: "upload" },
  "/sandbox": { label: "Sandbox", icon: "viewColumns" },
} as const;

export type WorkbenchArea = keyof typeof directAreas | "/gateway";
export type BoardArea = WorkbenchArea | "/admin/access";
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
  showWorkbench,
  showAccess,
  enterAccess,
  onDestination,
}: {
  area: BoardArea;
  namespace: string | null;
  workspace?: GatewayWorkspace;
  showOperator: boolean;
  showWorkbench: boolean;
  showAccess: boolean;
  enterAccess: () => AccessEntryState;
  onDestination?: MouseEventHandler<Element>;
}) {
  const entry = useRouterState({ select: (state) => state.location.state.__TSR_key });
  const [disclosure, setDisclosure] = useState<{ entry: typeof entry; collapsed: boolean }>();
  const [adminDisclosure, setAdminDisclosure] = useState<typeof disclosure>();
  const activeAccess = area === "/admin/access";
  const adminCollapsed =
    adminDisclosure?.entry === entry && adminDisclosure ? adminDisclosure.collapsed : !activeAccess;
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
    <>
      {showWorkbench && (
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
      )}
      {showAccess && (
        <SideNavSection title="Administration" isHeaderHidden>
          <SideNavItem
            label="Admin"
            icon="lock"
            data-board-nav="admin"
            data-board-access
            xstyle={activeAccess ? styles.activeBranch : undefined}
            collapsible={{
              isCollapsed: adminCollapsed,
              onCollapsedChange: (next) => setAdminDisclosure({ entry, collapsed: next }),
            }}
          >
            <Destination
              to="/admin/access"
              search={{}}
              state={activeAccess ? true : enterAccess}
              label="Access"
              isSelected={activeAccess}
              preload={false}
              data-board-nav="access"
              data-board-access
              onClick={onDestination}
            />
          </SideNavItem>
        </SideNavSection>
      )}
    </>
  );
}
