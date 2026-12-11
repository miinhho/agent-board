type Phase = "revoking" | "checking" | "unconfirmed" | "failed";
type Operation = { generation: string; phase: Phase };

export function createAccountOperation() {
  let operation: Operation | undefined;
  const listeners = new Set<() => void>();

  function publish(next: Operation | undefined) {
    operation = next;
    for (const listener of listeners) listener();
  }

  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    get: () => operation,
    begin(generation: string, recheck: boolean) {
      if (
        operation?.generation === generation &&
        (operation.phase === "revoking" || operation.phase === "checking")
      ) {
        return;
      }
      const owner = { generation, phase: recheck ? "checking" : "revoking" } as const;
      publish(owner);
      let current: Operation = owner;
      return {
        owns: () => operation === current,
        update(phase: Phase) {
          if (operation !== current) return;
          current = { generation, phase };
          publish(current);
        },
        clear() {
          if (operation === current) publish(undefined);
        },
      };
    },
  };
}
