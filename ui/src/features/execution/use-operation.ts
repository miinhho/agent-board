import { useEffect, useRef, useState } from "react";
import type { ApiFailure, ApiResult } from "../../server/session.server";
import { failureMessages } from "./execution-ui";

type OperationState = {
  pending: boolean;
  retry: boolean;
  completed?: boolean;
  problem?: ApiFailure;
};

export function useOperation<T, R>(write: (operationId: string, data: T) => Promise<ApiResult<R>>) {
  const [state, setState] = useState<OperationState>({ pending: false, retry: false });
  const active = useRef(false);
  const busyOrCompleted = useRef(false);
  const draft = useRef<{ id: string; data: T } | null>(null);

  useEffect(() => {
    active.current = true;
    return () => {
      active.current = false;
    };
  }, []);

  async function send(data: T) {
    if (busyOrCompleted.current) return;
    const wasUncertain = draft.current !== null;
    const attempt = draft.current ?? { id: crypto.randomUUID(), data };
    busyOrCompleted.current = true;
    setState({ pending: true, retry: wasUncertain });
    let result: ApiResult<R>;
    try {
      result = await write(attempt.id, attempt.data);
    } catch {
      result = { ok: false, reason: "unavailable" };
    }
    if (!active.current) return;
    if (!result.ok) {
      busyOrCompleted.current = false;
      const retry = result.reason === "unavailable" || wasUncertain;
      draft.current = retry ? attempt : null;
      setState({ pending: false, retry, problem: result.reason });
    } else {
      draft.current = null;
      setState({ pending: false, retry: false, completed: true });
    }
    return result;
  }

  return {
    ...state,
    send,
    retryLast() {
      if (draft.current) return send(draft.current.data);
    },
  };
}

export function operationFailure(problem: ApiFailure, retry: boolean) {
  if (!retry) return failureMessages[problem];
  const retryHint =
    "The operation may already have completed. Retry to send the same request without duplicating it.";
  return problem === "unavailable" ? retryHint : `${failureMessages[problem]} ${retryHint}`;
}
