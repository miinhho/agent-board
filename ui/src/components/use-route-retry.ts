import { useMatch, useRouter } from "@tanstack/react-router";

export function useRouteRetry() {
  const router = useRouter();
  const id = useMatch({ strict: false, select: (match) => match.id });
  return () => void router.invalidate({ filter: (match) => match.id === id, forcePending: true });
}
