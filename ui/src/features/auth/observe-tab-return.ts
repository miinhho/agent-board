export function observeTabReturn(refresh: () => void) {
  function onFocus() {
    if (document.visibilityState === "visible") refresh();
  }
  function onShow(event: PageTransitionEvent) {
    if (event.persisted) onFocus();
  }
  window.addEventListener("focus", onFocus);
  document.addEventListener("visibilitychange", onFocus);
  window.addEventListener("pageshow", onShow);
  return () => {
    window.removeEventListener("focus", onFocus);
    document.removeEventListener("visibilitychange", onFocus);
    window.removeEventListener("pageshow", onShow);
  };
}
