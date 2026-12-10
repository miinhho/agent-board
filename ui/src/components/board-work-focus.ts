export function focusBoardWork() {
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
