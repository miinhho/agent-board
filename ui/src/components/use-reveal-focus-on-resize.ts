import { useEffect } from "react";
import type { RefObject } from "react";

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
        const { top, bottom } = focused.getBoundingClientRect();
        const viewportHeight = document.documentElement.clientHeight;
        // Scroll only the document's block axis; local comparison scroll positions are independent.
        if (top < 0 && bottom <= viewportHeight) {
          window.scrollBy({ top: Math.floor(top), behavior: "instant" });
        }
        if (top >= 0 && bottom > viewportHeight) {
          window.scrollBy({ top: Math.ceil(bottom - viewportHeight), behavior: "instant" });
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
