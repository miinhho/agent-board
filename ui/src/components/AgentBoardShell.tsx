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
import { useRouter } from "@tanstack/react-router";
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import type { FocusEvent, MouseEvent, ReactNode } from "react";
import { readSession, signOut } from "../features/auth/session.functions";
import { clearInboxQueries } from "../features/inbox/inbox-location";
import { AppearanceControl } from "./AppearanceControl";
import { BoardNavigation } from "./BoardNavigation";
import type { BoardArea, gatewayWorkspaces } from "./BoardNavigation";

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

function focusWork() {
  const main = document.querySelector<HTMLElement>("main, [role='main']");
  const target =
    main?.querySelector<HTMLElement>("[data-board-gateway-work] h2") ??
    main?.querySelector<HTMLElement>("h1") ??
    main;
  if (!target) return;
  if (!target.hasAttribute("tabindex")) target.tabIndex = -1;
  target.focus({ preventScroll: true });
  const stickyBar = document.querySelector<HTMLElement>("[data-board-toolbar]");
  const bounds = target.getBoundingClientRect();
  if (
    bounds.top < (stickyBar?.getBoundingClientRect().bottom ?? 0) ||
    bounds.top >= window.innerHeight
  ) {
    target.scrollIntoView({ block: "center", inline: "nearest" });
  }
}

function visibleNavigation(id: string | undefined) {
  if (!id) return;
  for (const node of document.querySelectorAll<HTMLElement>("[data-board-nav]")) {
    if (node.dataset.boardNav === id && node.getClientRects().length && !node.closest("[inert]")) {
      return node;
    }
  }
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
  gateway?: { workspace: keyof typeof gatewayWorkspaces; showOperator: boolean };
  user: User;
  generation: string;
  namespace: string | null;
  onNamespaceChange: (namespace: string | null) => void;
  confirmSignOut?: () => boolean;
  onSignOutFailure?: () => void;
  onSignOutUnconfirmed?: () => void;
  children: ReactNode;
}) {
  const router = useRouter();
  const collapsed = useSyncExternalStore(
    observeCollapsePreference,
    readCollapsePreference,
    () => false,
  );
  const [drawerOpen, setDrawerOpen] = useState(false);
  const drawer = useRef<HTMLDialogElement>(null);
  const drawerToggle = useRef<HTMLButtonElement>(null);
  const lastNavigationFocus = useRef<HTMLElement | null>(null);
  const detachedDrawerFocus = useRef<HTMLElement | null>(null);
  const account = useRef<HTMLButtonElement>(null);
  const checkSession = useRef<HTMLButtonElement>(null);
  const [accountOpen, setAccountOpen] = useState(false);
  const operation = useSyncExternalStore(
    router.accountOperation.subscribe,
    router.accountOperation.get,
    () => undefined,
  );
  const phase = operation?.generation === generation ? operation.phase : undefined;
  const busy = phase === "revoking" || phase === "checking";
  // Gateway owns its editor's write barrier while the POST is in flight.
  // After a lost reply, no protected work is shown before re-verification.
  const canDismissAccount = !busy || (phase === "revoking" && confirmSignOut !== undefined);
  const locked = !canDismissAccount || phase === "unconfirmed";
  const showOperator = area === "/gateway" && !locked && gateway?.showOperator === true;

  const attachDrawer = useCallback((dialog: HTMLDialogElement | null) => {
    if (!dialog) return;
    drawer.current = dialog;
    return () => {
      if (dialog.open) {
        const active = dialog.ownerDocument.activeElement;
        if (active instanceof HTMLElement && dialog.contains(active)) {
          detachedDrawerFocus.current = active;
        }
        // AppShell removes this slot at md. Release the browser's modal
        // focus restriction before the desktop controls receive focus.
        dialog.close();
      }
      drawer.current = null;
    };
  }, []);

  const closeDrawer = useCallback((restoreFocus: boolean) => {
    drawer.current?.close();
    setDrawerOpen(false);
    if (restoreFocus) drawerToggle.current?.focus({ preventScroll: true });
  }, []);

  function trackNavigationFocus(event: FocusEvent) {
    const node = event.target;
    lastNavigationFocus.current =
      node instanceof HTMLElement && (node.dataset.boardNav || drawer.current?.contains(node))
        ? node
        : null;
  }

  const handleBreakpointChange = useCallback(
    (mobile: boolean) => {
      const drawerFocus = detachedDrawerFocus.current;
      const previous = drawerFocus ?? lastNavigationFocus.current;
      detachedDrawerFocus.current = null;
      if (!mobile) closeDrawer(false);
      if (!previous || (previous.isConnected && previous.getClientRects().length)) return;
      if (!drawerFocus && document.activeElement !== document.body) return;
      const target = mobile
        ? drawerToggle.current
        : (visibleNavigation(previous.dataset.boardNav) ??
          (previous.dataset.boardNav && previous.dataset.boardNav !== "drawer-toggle"
            ? visibleNavigation("gateway")
            : undefined) ??
          visibleNavigation("collapse"));
      target?.focus({ preventScroll: true });
    },
    [closeDrawer],
  );

  useLayoutEffect(() => {
    if (showOperator) return;
    const previous = lastNavigationFocus.current;
    if (
      previous?.dataset.boardOperator &&
      !previous.isConnected &&
      document.activeElement === document.body
    ) {
      (
        visibleNavigation("gateway") ??
        drawerToggle.current ??
        visibleNavigation("collapse")
      )?.focus({ preventScroll: true });
    }
  }, [showOperator]);

  useEffect(() => {
    return router.subscribe("onBeforeNavigate", ({ fromLocation, toLocation }) => {
      if (!drawer.current?.open || !fromLocation || fromLocation.href === toLocation.href) {
        return;
      }
      closeDrawer(false);
      // The source shell can unmount before the destination (including an error) renders.
      const stopBefore = router.subscribe("onBeforeNavigate", (event) => {
        if (event.toLocation.href !== toLocation.href) stop();
      });
      const stopRendered = router.subscribe("onRendered", (event) => {
        if (event.toLocation.href !== toLocation.href) return;
        stop();
        focusWork();
      });
      function stop() {
        stopBefore();
        stopRendered();
      }
    });
  }, [closeDrawer, router]);

  function activateDrawerLink(event: MouseEvent<Element>) {
    const target = event.currentTarget;
    if (
      event.defaultPrevented ||
      event.button !== 0 ||
      event.altKey ||
      event.ctrlKey ||
      event.metaKey ||
      event.shiftKey ||
      !(target instanceof HTMLAnchorElement) ||
      (target.target && target.target !== "_self") ||
      target.href !== window.location.href
    ) {
      return;
    }
    event.preventDefault();
    closeDrawer(false);
    focusWork();
  }

  async function finishSignOut() {
    clearInboxQueries();
    router.startIntents.clear();
    router.clearCache();
    const destination = { to: "/", search: {}, replace: true, ignoreBlocker: true } as const;
    try {
      await router.navigate(destination);
      if (
        router.state.matches.some(
          (match) => match.routeId === "/" && match.loaderData?.session?.state === "signed-out",
        )
      ) {
        router.clearCache();
        focusWork();
        return;
      }
    } catch {
      // Revocation was confirmed; a client routing failure cannot restore the session.
    }
    window.location.replace(router.buildLocation(destination).publicHref);
  }

  function reloadAccount() {
    clearInboxQueries();
    router.startIntents.clear();
    router.clearCache();
    return router.invalidate({ sync: true });
  }

  async function handleSignOut(recheck: boolean) {
    if (busy || (!recheck && confirmSignOut && !confirmSignOut())) return;
    const attempt = router.accountOperation.begin(generation, recheck);
    if (!attempt) return;
    function currentSession() {
      const data = router.state.matches.at(-1)?.loaderData;
      if (data && typeof data === "object" && "session" in data) return data.session;
    }
    function currentAttempt() {
      if (!attempt?.owns()) return false;
      const session = currentSession();
      if (session?.state !== "signed-in" || session.generation === generation) return true;
      attempt.clear();
      return false;
    }
    if (!recheck) {
      await signOut({ data: generation }).catch(() => undefined);
      if (!currentAttempt()) return;
      onSignOutUnconfirmed?.();
      attempt.update("checking");
    }

    const session = await readSession().catch(() => ({ state: "unavailable" }) as const);
    if (!currentAttempt()) return;
    if (session.state === "signed-out") {
      await finishSignOut();
      attempt.clear();
      return;
    }
    if (session.state === "unavailable") {
      attempt.update("unconfirmed");
      return;
    }
    if (session.generation !== generation) {
      await reloadAccount();
      attempt.clear();
      return;
    }

    const routeId = router.state.matches.at(-1)?.routeId;
    await router.invalidate({ sync: true, filter: (match) => match.routeId === routeId });
    if (!currentAttempt()) return;
    const current = currentSession();
    if (current?.state === "signed-out") {
      await finishSignOut();
      attempt.clear();
    } else if (current?.state === "signed-in") {
      if (routeId === area) onSignOutFailure?.();
      attempt.update("failed");
    } else {
      attempt.update("unconfirmed");
    }
  }

  useLayoutEffect(() => {
    if (phase === "unconfirmed" || phase === "checking") setAccountOpen(true);
    else if (phase === "failed") {
      setAccountOpen(false);
      if (document.activeElement === document.body) account.current?.focus({ preventScroll: true });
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
                if (canDismissAccount) setAccountOpen(open);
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
                      onClick={() => setAccountOpen(false)}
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
        {phase === "checking" && !accountOpen && <output>Checking session…</output>}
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
