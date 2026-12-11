import { useRouter, useRouterState } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import type { MouseEvent, RefObject } from "react";
import type { ExecutionSearch } from "./execution-search";

export type ExecutionListSource = { key: string; href: string };
type RowSource = ExecutionListSource & { rowId: string };
type Origin = RowSource & { index: number; scrollY: number; tableScrollLeft: number };
type Entry = { key: string; origin?: Origin; returned?: Origin };

declare module "@tanstack/history" {
  interface HistoryState {
    executionRowSource?: RowSource;
    executionReturnFor?: string;
  }
}

function comparisonViewport(pane: HTMLElement | null) {
  return pane?.querySelector("#execution-run-comparison")?.closest<HTMLElement>('[role="group"]');
}

export function useExecutionNavigation(
  pane: RefObject<HTMLElement | null>,
  view: string,
  selected: boolean,
  lists: ExecutionSearch,
) {
  const router = useRouter();
  const location = useRouterState({ select: (state) => state.resolvedLocation ?? state.location });
  const { __TSR_key: key, __TSR_index: index } = location.state;
  const entries = useRef(new Map<number, Entry>());
  const previous = useRef({ key, index, view, selected });
  const href = router.buildLocation({ to: "/", search: lists }).href;

  useEffect(() => {
    const history = router.history;
    const known = entries.current;
    let current = history.location.state;
    return history.subscribe(({ location: next, action }) => {
      const from = current;
      current = next.state;
      const slot = current.__TSR_index;
      const nextKey = current.__TSR_key;
      if (!nextKey) return;

      if (action.type === "PUSH") {
        for (const visited of known.keys()) {
          if (visited >= slot) known.delete(visited);
        }
        const entry: Entry = { key: nextKey };
        const source = current.executionRowSource;
        if (source && source.key === from.__TSR_key && slot === from.__TSR_index + 1) {
          known.set(from.__TSR_index, { key: source.key });
          entry.origin = {
            ...source,
            index: from.__TSR_index,
            scrollY: window.scrollY,
            tableScrollLeft: comparisonViewport(pane.current)?.scrollLeft ?? 0,
          };
        } else if (current.executionReturnFor && current.executionReturnFor === from.__TSR_key) {
          const detail = known.get(from.__TSR_index);
          if (detail && detail.key === from.__TSR_key) entry.returned = detail.origin;
        }
        known.set(slot, entry);
      } else if (known.get(slot)?.key !== nextKey) {
        known.set(slot, { key: nextKey });
      }
    });
  }, [router, pane]);

  useEffect(() => {
    const last = previous.current;
    if (last.key === key) return;
    previous.current = { key, index, view, selected };
    if (!selected && !last.selected && last.view === view) return;

    const detail = entries.current.get(last.index);
    const priorOrigin = detail && detail.key === last.key ? detail.origin : undefined;
    const exactOrigin =
      priorOrigin && priorOrigin.key === key && priorOrigin.href === href ? priorOrigin : undefined;
    const entry = entries.current.get(index);
    const returned =
      entry && entry.key === key && entry.returned?.href === href ? entry.returned : undefined;
    const origin = selected ? undefined : (exactOrigin ?? returned);
    const row = origin && document.getElementById(origin.rowId);
    if (entry && returned) {
      // POP positions belong to the router; only a new canonical entry needs this copy.
      delete entry.returned;
      window.scrollTo(0, returned.scrollY);
      const viewport = comparisonViewport(pane.current);
      if (viewport) viewport.scrollLeft = returned.tableScrollLeft;
    }
    if (row && pane.current?.contains(row)) {
      row.focus({ preventScroll: true });
      const bounds = row.getBoundingClientRect();
      const banner = document.querySelector('[role="banner"]');
      const minTop =
        banner && getComputedStyle(banner).position === "sticky"
          ? banner.getBoundingClientRect().bottom
          : 0;
      const focus = getComputedStyle(row);
      const outset = parseFloat(focus.outlineWidth) + parseFloat(focus.outlineOffset);
      const top = bounds.top - outset;
      const bottom = bounds.bottom + outset;
      if (top < minTop) window.scrollBy({ top: top - minTop, behavior: "instant" });
      else if (bottom > window.innerHeight) {
        window.scrollBy({ top: bottom - window.innerHeight, behavior: "instant" });
      }
    } else {
      pane.current?.querySelector<HTMLElement>("h1, #runs-heading")?.focus();
    }
  }, [href, index, key, pane, selected, view]);

  function returnToList(event: MouseEvent<HTMLAnchorElement>) {
    if (event.button !== 0 || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey)
      return;
    const history = router.history;
    if (history.location.state.__TSR_key !== key) return;
    const detail = entries.current.get(index);
    const origin = detail && detail.key === key ? detail.origin : undefined;
    // A matching URL is not enough: returning must reach the witnessed list entry.
    if (
      origin?.href === href &&
      origin.index === index - 1 &&
      entries.current.get(origin.index)?.key === origin.key
    ) {
      event.preventDefault();
      history.back();
    }
  }

  return { key, listSource: key ? { key, href } : undefined, returnToList };
}
