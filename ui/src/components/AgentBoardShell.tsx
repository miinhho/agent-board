import { AppShell, useAppShellMobile } from "@astryxdesign/core/AppShell";
import { Button } from "@astryxdesign/core/Button";
import { MobileNav, MobileNavToggle } from "@astryxdesign/core/MobileNav";
import { Popover } from "@astryxdesign/core/Popover";
import { Selector } from "@astryxdesign/core/Selector";
import { SideNav, SideNavCollapseButton } from "@astryxdesign/core/SideNav";
import { HStack, VStack } from "@astryxdesign/core/Stack";
import { Text } from "@astryxdesign/core/Text";
import { borderVars, colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import type { ReactNode } from "react";
import { useBoardSignOut, type BoardSignOut } from "../features/auth/use-board-sign-out";
import type { GatewayWorkspace } from "../features/gateway/gateway-workspaces";
import { AppearanceControl } from "./AppearanceControl";
import { BoardNavigation } from "./BoardNavigation";
import type { BoardArea } from "./BoardNavigation";
import { useBoardDrawer } from "./use-board-drawer";

const styles = stylex.create({
  toolbar: {
    paddingBlock: spacingVars["--spacing-2"],
    paddingInline: spacingVars["--spacing-4"],
    backgroundColor: colorVars["--color-background-body"],
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
  },
  sidebar: { backgroundColor: colorVars["--color-background-body"] },
  scope: { minWidth: 0, flex: "1 1 8rem" },
  account: { flexShrink: 0, marginInlineStart: "auto" },
  content: { minWidth: 0, padding: spacingVars["--spacing-6"] },
  narrowContent: { padding: spacingVars["--spacing-4"] },
  boundedContent: { maxInlineSize: "68rem", marginInline: "auto" },
});

const railStorageKey = "agent-board:navigation-collapsed";
const railChangeEvent = "agent-board:navigation-changed";
let collapsedWithoutStorage = false;

function readCollapsePreference() {
  try {
    return window.localStorage.getItem(railStorageKey) === "true";
  } catch {
    return collapsedWithoutStorage;
  }
}

function saveCollapsePreference(collapsed: boolean) {
  collapsedWithoutStorage = collapsed;
  try {
    window.localStorage.setItem(railStorageKey, String(collapsed));
  } catch {
    // The preference still works for this tab without storage.
  }
  window.dispatchEvent(new Event(railChangeEvent));
}

function observeCollapsePreference(notify: () => void) {
  window.addEventListener(railChangeEvent, notify);
  window.addEventListener("storage", notify);
  return () => {
    window.removeEventListener(railChangeEvent, notify);
    window.removeEventListener("storage", notify);
  };
}

function WorkArea({
  area,
  children,
  onBreakpointChange,
}: {
  area: BoardArea;
  children: ReactNode;
  onBreakpointChange: (mobile: boolean) => void;
}) {
  const { isMobile } = useAppShellMobile();
  // Astryx remounts the header at md; its main slot stays mounted.
  const previous = useRef(isMobile);
  useLayoutEffect(() => {
    if (isMobile === previous.current) return;
    previous.current = isMobile;
    onBreakpointChange(isMobile);
  }, [isMobile, onBreakpointChange]);
  return (
    <VStack
      gap={4}
      xstyle={[
        styles.content,
        isMobile && styles.narrowContent,
        area !== "/" && styles.boundedContent,
      ]}
      data-board-gateway-work={area === "/gateway" || undefined}
    >
      {children}
    </VStack>
  );
}

type User = { subject: string; namespaces: string[] };

export function AgentBoardShell({
  area,
  gateway,
  user,
  generation,
  namespace,
  onNamespaceChange,
  confirmSignOut,
  onSignOutFailure,
  onSignOutUnconfirmed,
  children,
}: {
  area: BoardArea;
  gateway?: { workspace: GatewayWorkspace; showOperator: boolean };
  user: User;
  generation: string;
  namespace: string | null;
  onNamespaceChange: (namespace: string | null) => void;
  children: ReactNode;
} & BoardSignOut) {
  const collapsed = useSyncExternalStore(
    observeCollapsePreference,
    readCollapsePreference,
    () => false,
  );
  const { phase, busy, locked, canDismissAccount, handleSignOut } = useBoardSignOut({
    area,
    generation,
    confirmSignOut,
    onSignOutFailure,
    onSignOutUnconfirmed,
  });
  const account = useRef<HTMLButtonElement>(null);
  const checkSession = useRef<HTMLButtonElement>(null);
  const [accountChoice, setAccountChoice] = useState<{
    phase: typeof phase;
    generation: string;
    open: boolean;
  }>();
  const choice = accountChoice?.generation === generation ? accountChoice : undefined;
  const accountOpen =
    choice && choice.phase === phase
      ? choice.open
      : phase === "checking" || phase === "unconfirmed" || (phase === "revoking" && !!choice?.open);
  const showOperator = area === "/gateway" && !locked && gateway?.showOperator === true;

  const {
    drawerOpen,
    setDrawerOpen,
    drawerToggle,
    attachDrawer,
    closeDrawer,
    trackNavigationFocus,
    handleBreakpointChange,
    activateDrawerLink,
  } = useBoardDrawer(showOperator);

  useLayoutEffect(() => {
    if (phase === "failed" && document.activeElement === document.body) {
      account.current?.focus({ preventScroll: true });
    }
  }, [phase]);

  useLayoutEffect(() => {
    if (phase === "unconfirmed" && accountOpen) {
      checkSession.current?.focus({ preventScroll: true });
    }
  }, [accountOpen, phase]);

  const navigation = { area, namespace, workspace: gateway?.workspace, showOperator };

  return (
    <AppShell
      height="auto"
      variant="section"
      contentPadding={0}
      onFocusCapture={trackNavigationFocus}
      sideNav={
        !locked && (
          <SideNav
            aria-label="Primary navigation"
            xstyle={styles.sidebar}
            header={
              <SideNavCollapseButton
                data-board-nav="collapse"
                label={collapsed ? "Expand navigation" : "Collapse navigation"}
              />
            }
            collapsible={{
              isCollapsed: collapsed,
              onCollapsedChange: saveCollapsePreference,
              hasButton: false,
            }}
          >
            <BoardNavigation {...navigation} />
          </SideNav>
        )
      }
      mobileNav={{
        hasToggle: false,
        isOpen: drawerOpen,
        onOpenChange: (open) => {
          if (open) setDrawerOpen(true);
          else closeDrawer(true);
        },
        content: (
          <MobileNav ref={attachDrawer} header="Agent Board" side="start">
            {!locked && <BoardNavigation {...navigation} onDestination={activateDrawerLink} />}
          </MobileNav>
        ),
      }}
      // TopNav's responsive provider remounts its content. The banner slot keeps
      // these controls and their open layers mounted while the rail changes.
      banner={
        <HStack
          gap={3}
          align="center"
          justify="between"
          wrap="wrap"
          xstyle={styles.toolbar}
          data-board-toolbar=""
        >
          <HStack gap={2} align="center">
            {!locked && (
              <MobileNavToggle
                ref={drawerToggle}
                label="Open navigation"
                data-board-nav="drawer-toggle"
              />
            )}
            <Text>Agent Board</Text>
          </HStack>
          <HStack
            align="center"
            justify="center"
            as="section"
            aria-label="Work context"
            xstyle={styles.scope}
          >
            {!locked &&
              (user.namespaces.length ? (
                <Selector
                  label="Namespace"
                  isLabelHidden
                  hasClear
                  options={user.namespaces}
                  value={namespace}
                  onChange={onNamespaceChange}
                  placeholder="Choose a scope"
                  width="min(12rem, 100%)"
                />
              ) : (
                <Text color="secondary">No scopes are available to this account.</Text>
              ))}
          </HStack>
          <HStack gap={2} align="center" xstyle={styles.account}>
            <AppearanceControl />
            {/* Changing native popover mode would dismiss the open Account panel. */}
            <Popover
              label="Account"
              alignment="end"
              isOpen={accountOpen}
              onOpenChange={(open) => {
                if (canDismissAccount) setAccountChoice({ open, generation, phase });
              }}
              hasEscapeDismiss={canDismissAccount}
              hasLightDismiss={false}
              hasCloseButton={false}
              isEnabled={!busy}
              content={
                <VStack gap={2}>
                  {!locked && (
                    <Text as="p" wordBreak="break-word">
                      {user.subject}
                    </Text>
                  )}
                  {phase === "unconfirmed" || phase === "checking" ? (
                    <>
                      {phase === "checking" && <output>Checking session…</output>}
                      {phase === "unconfirmed" && (
                        <p role="alert">Sign-out status is unconfirmed.</p>
                      )}
                      <Button
                        ref={checkSession}
                        label="Check session"
                        isLoading={busy}
                        onClick={() => void handleSignOut(true)}
                      />
                    </>
                  ) : (
                    <Button
                      label="Sign out"
                      isLoading={busy}
                      onClick={() => void handleSignOut(false)}
                    />
                  )}
                  {canDismissAccount && (
                    <Button
                      label="Close account"
                      variant="ghost"
                      onClick={() => setAccountChoice({ open: false, generation, phase })}
                    />
                  )}
                </VStack>
              }
            >
              <Button ref={account} label="Account" variant="ghost" />
            </Popover>
          </HStack>
        </HStack>
      }
    >
      <WorkArea area={area} onBreakpointChange={handleBreakpointChange}>
        {phase === "failed" && <p role="alert">Sign-out failed. Try again from Account.</p>}
        {phase === "unconfirmed" && !accountOpen && (
          <p role="alert">Sign-out status is unconfirmed. Open Account to check your session.</p>
        )}
        <section hidden={locked}>
          <VStack gap={4}>{children}</VStack>
        </section>
      </WorkArea>
    </AppShell>
  );
}
