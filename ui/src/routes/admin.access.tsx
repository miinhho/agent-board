import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { AccessScreen } from "../features/access/AccessScreen";
import { getAccess } from "../features/access/access.functions";
import { accessSearch } from "../features/access/access-input";
import { privateHeaders } from "../server/private-response";

export const Route = createFileRoute("/admin/access")({
  validateSearch: accessSearch,
  loaderDeps: ({ search }) => search,
  loader: ({ deps, abortController }) => getAccess({ data: deps, signal: abortController.signal }),
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: () => (
    <main>
      <Heading level={1}>Access</Heading>
      <output>Loading Access…</output>
    </main>
  ),
  errorComponent: AccessError,
  component: AdminAccess,
});

function AccessError() {
  const router = useRouter();
  return (
    <main>
      <Heading level={1}>Access</Heading>
      <p role="alert">Access could not load this request.</p>
      <Button label="Try again" onClick={() => void router.invalidate()} />
    </main>
  );
}

function AdminAccess() {
  const router = useRouter();
  const origin = useRouterState({ select: (state) => state.location.href });
  return (
    <AccessScreen
      result={Route.useLoaderData()}
      search={Route.useSearch()}
      location={origin}
      refresh={() => router.invalidate({ sync: true })}
      isCurrent={() => router.latestLocation.href === origin}
    />
  );
}
