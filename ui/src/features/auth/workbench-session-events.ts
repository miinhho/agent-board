import { observeTabReturn } from "./observe-tab-return";

let workbenchChannel: BroadcastChannel | undefined;

function channel() {
  return (workbenchChannel ??= new BroadcastChannel("agent-board:workbench-session"));
}

export function notifyWorkbenchSessionChanged() {
  channel().postMessage(null);
}

export function observeWorkbenchSession(refresh: () => void) {
  const stopTabReturn = observeTabReturn(refresh);
  const messages = channel();
  messages.addEventListener("message", refresh);
  return () => {
    stopTabReturn();
    messages.removeEventListener("message", refresh);
  };
}
