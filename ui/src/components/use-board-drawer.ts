import { useRouter } from "@tanstack/react-router";
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import type { FocusEvent, MouseEvent } from "react";
import { focusBoardWork } from "./board-work-focus";

function visibleNavigation(id: string | undefined) {
  if (!id) return;
  for (const node of document.querySelectorAll<HTMLElement>("[data-board-nav]")) {
    if (node.dataset.boardNav === id && node.getClientRects().length && !node.closest("[inert]")) {
      return node;
    }
  }
}

export function useBoardDrawer(showOperator: boolean, showAccess: boolean) {
  const router = useRouter();
  const [drawerOpen, setDrawerOpen] = useState(false);
  const drawer = useRef<HTMLDialogElement>(null);
  const drawerToggle = useRef<HTMLButtonElement>(null);
  const lastNavigationFocus = useRef<HTMLElement | null>(null);
  const detachedDrawerFocus = useRef<HTMLElement | null>(null);

  const attachDrawer = useCallback((dialog: HTMLDialogElement | null) => {
    if (!dialog) return;
    drawer.current = dialog;
    return () => {
      if (dialog.open) {
        const active = dialog.ownerDocument.activeElement;
        if (active instanceof HTMLElement && dialog.contains(active)) {
          detachedDrawerFocus.current = active;
        }
        // Release the native modal before handing focus to the desktop rail.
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
          (previous.hasAttribute("data-board-access")
            ? visibleNavigation("admin")
            : previous.dataset.boardNav && previous.dataset.boardNav !== "drawer-toggle"
              ? visibleNavigation("gateway")
              : undefined) ??
          visibleNavigation("collapse"));
      target?.focus({ preventScroll: true });
    },
    [closeDrawer],
  );

  useLayoutEffect(() => {
    const previous = lastNavigationFocus.current;
    if (!previous || previous.isConnected || document.activeElement !== document.body) return;
    const branch =
      !showAccess && previous.hasAttribute("data-board-access")
        ? "admin"
        : !showOperator && previous.dataset.boardOperator
          ? "gateway"
          : undefined;
    if (!branch) return;
    if (branch === "admin" && drawer.current?.open) closeDrawer(false);
    const target =
      visibleNavigation(branch) ??
      visibleNavigation("drawer-toggle") ??
      visibleNavigation("collapse");
    if (target) target.focus({ preventScroll: true });
    else focusBoardWork();
  }, [closeDrawer, showAccess, showOperator]);

  useEffect(() => {
    const unsubscribe = router.subscribe("onBeforeNavigate", ({ fromLocation, toLocation }) => {
      if (!drawer.current?.open || !fromLocation || fromLocation.href === toLocation.href) return;
      router.drawerFocusTarget = toLocation.href;
      closeDrawer(false);
    });
    return unsubscribe;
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
    focusBoardWork();
  }

  return {
    drawerOpen,
    setDrawerOpen,
    drawerToggle,
    attachDrawer,
    closeDrawer,
    trackNavigationFocus,
    handleBreakpointChange,
    activateDrawerLink,
  };
}
