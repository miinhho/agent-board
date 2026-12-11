import { observeTabReturn } from "../auth/observe-tab-return";

let accessSessionChannel: BroadcastChannel | undefined;

function channel() {
  return (accessSessionChannel ??= new BroadcastChannel("agent-board:access-session"));
}

export function notifyAccessSessionChanged() {
  channel().postMessage(null);
}

export function observeAccessSession(refresh: () => void) {
  const stopTabReturn = observeTabReturn(refresh);
  const messages = channel();
  // The notification carries no identity or authority. Always re-read the actual cookie.
  messages.addEventListener("message", refresh);
  return () => {
    stopTabReturn();
    messages.removeEventListener("message", refresh);
  };
}
