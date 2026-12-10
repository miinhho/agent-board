import { useEffect } from "react";
import type { RefObject } from "react";

function scrollPadding(value: string, height: number) {
  const length = Number.parseFloat(value) || 0;
  return value.endsWith("%") ? (length * height) / 100 : length;
}

function focusOutset(focused: HTMLElement) {
  const style = getComputedStyle(focused);
  if (style.outlineStyle !== "none") {
    return Math.max(0, parseFloat(style.outlineWidth) + parseFloat(style.outlineOffset)) + 1;
  }
  if (!focused.matches(":focus-visible")) return 0;
  const width = parseFloat(style.getPropertyValue("--focus-outline-width")) || 0;
  const offset = parseFloat(style.getPropertyValue("--focus-outline-offset")) || 0;
  return Math.max(2, width + offset) + 1;
}

function stickyBannerBottom(target: DOMRect, top: number) {
  const banner = document.querySelector('[role="banner"], body > header');
  if (!banner) return top;
  const { position } = getComputedStyle(banner);
  if (position !== "sticky" && position !== "fixed") return top;
  const bounds = banner.getBoundingClientRect();
  return bounds.top <= top && bounds.right > target.left && bounds.left < target.right
    ? Math.max(top, bounds.bottom)
    : top;
}

export function useRevealFocusOnResize(scope: RefObject<HTMLElement | null>, selector: string) {
  useEffect(() => {
    const section = scope.current;
    if (!section) return;
    let width = window.innerWidth;
    let height = window.innerHeight;
    let frame = 0;
    const revealFocusAfterResize = () => {
      if (width === window.innerWidth && height === window.innerHeight) return;
      width = window.innerWidth;
      height = window.innerHeight;
      cancelAnimationFrame(frame);
      const focused = document.activeElement;
      if (
        !(focused instanceof HTMLElement) ||
        !section.contains(focused) ||
        !focused.matches(selector)
      ) {
        return;
      }
      frame = requestAnimationFrame(() => {
        if (document.activeElement !== focused) return;
        const bounds = focused.getBoundingClientRect();
        const viewportHeight = document.documentElement.clientHeight;
        const padding = getComputedStyle(document.scrollingElement ?? document.documentElement);
        const maxBottom =
          viewportHeight - scrollPadding(padding.scrollPaddingBottom, viewportHeight);
        const minTop = stickyBannerBottom(
          bounds,
          scrollPadding(padding.scrollPaddingTop, viewportHeight),
        );
        const outset = focusOutset(focused);
        const top = bounds.top - outset;
        const bottom = bounds.bottom + outset;
        // Scroll only the document's block axis; local comparison scroll positions are independent.
        if (top < minTop && bottom <= maxBottom) {
          window.scrollBy({ top: Math.floor(top - minTop), behavior: "instant" });
        } else if (top >= minTop && bottom > maxBottom) {
          window.scrollBy({ top: Math.ceil(bottom - maxBottom), behavior: "instant" });
        }
      });
    };
    window.addEventListener("resize", revealFocusAfterResize);
    return () => {
      window.removeEventListener("resize", revealFocusAfterResize);
      cancelAnimationFrame(frame);
    };
  }, [scope, selector]);
}
