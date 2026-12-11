import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Text } from "@astryxdesign/core/Text";
import { TextInput } from "@astryxdesign/core/TextInput";
import { spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useState } from "react";
import type { FormEvent } from "react";
import { AgentBoardShell } from "../components/AgentBoardShell";
import { useRouteRetry } from "../components/use-route-retry";
import { AccessEntryLink } from "../features/access/AccessNavigation";
import { signIn } from "../features/auth/session.functions";
import { notifyWorkbenchSessionChanged } from "../features/auth/workbench-session-events";
import { ExecutionConsole } from "../features/execution/ExecutionConsole";
import { getExecution } from "../features/execution/execution.functions";
import { executionSearch } from "../features/execution/execution-search";
import { clearInboxQueries } from "../features/inbox/inbox-location";
import { privateHeaders } from "../server/private-response";

const styles = stylex.create({
  entry: {
    maxInlineSize: "30rem",
    paddingInline: spacingVars["--spacing-5"],
    paddingBlockStart: spacingVars["--spacing-12"],
    marginInline: "auto",
  },
  form: {
    display: "grid",
    gap: spacingVars["--spacing-3"],
    marginBlockStart: spacingVars["--spacing-5"],
  },
});

export const Route = createFileRoute("/")({
  validateSearch: executionSearch,
  loaderDeps: ({ search }) => search,
  loader: ({ deps, abortController }) =>
    getExecution({ data: deps, signal: abortController.signal }),
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: () => (
    <main>
      <output>Loading Agent Board…</output>
    </main>
  ),
  errorComponent: HomeLoadError,
  component: Home,
});

function HomeLoadError() {
  const retry = useRouteRetry();
  return (
    <main {...stylex.props(styles.entry)}>
      <h1>Agent Board</h1>
      <p role="alert">Agent Board could not load.</p>
      <Button label="Try again" onClick={retry} />
    </main>
  );
}

function Home() {
  const { session, result } = Route.useLoaderData();
  const search = Route.useSearch();
  const { namespace } = search;
  const navigate = Route.useNavigate();
  const router = useRouter();
  const origin = useRouterState({ select: (state) => state.location.href });

  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;

  if (session.state === "signed-in") {
    return (
      <AgentBoardShell
        area="/"
        user={session.user}
        generation={session.generation}
        namespace={active}
        onNamespaceChange={(next) => void navigate({ search: next ? { namespace: next } : {} })}
      >
        {active ? (
          <ExecutionConsole
            key={JSON.stringify([session.generation, active])}
            subject={session.user.subject}
            namespace={active}
            result={result}
            search={search}
            onSearch={(next) => void navigate({ search: next })}
            onActionNavigate={(next) => {
              if (router.latestLocation.href === origin) void navigate({ search: next });
            }}
            refresh={() => {
              if (router.latestLocation.href === origin) void router.invalidate();
            }}
          />
        ) : (
          <section aria-labelledby="execution-scope">
            <Heading id="execution-scope" level={1}>
              Execution
            </Heading>
            {namespace ? (
              <p role="alert">You do not have access to this namespace.</p>
            ) : session.user.namespaces.length > 0 ? (
              <p>Choose a namespace to view its tasks and runs.</p>
            ) : null}
          </section>
        )}
      </AgentBoardShell>
    );
  }

  if (session.state === "unavailable") {
    return (
      <main {...stylex.props(styles.entry)}>
        <Heading level={1}>Agent Board</Heading>
        <p role="alert">Agent Board could not verify your session.</p>
        <Button label="Try again" onClick={() => void router.invalidate()} />
        <AccessEntryLink />
      </main>
    );
  }
  return (
    <SignIn
      onSignedIn={() => {
        clearInboxQueries();
        router.startIntents.clear();
        return router.invalidate();
      }}
    />
  );
}

function SignIn({ onSignedIn }: { onSignedIn: () => Promise<void> }) {
  const [token, setToken] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending) return;
    setPending(true);
    setError("");
    setToken("");
    try {
      const result = await signIn({ data: token });
      if (result.ok) {
        notifyWorkbenchSessionChanged();
        await onSignedIn();
      } else {
        setError(
          result.reason === "credential"
            ? "Enter a valid user token."
            : "Sign-in is unavailable. Try again.",
        );
      }
    } catch {
      setError("Sign-in failed. Check your token and try again.");
    } finally {
      setPending(false);
    }
  }

  return (
    <main {...stylex.props(styles.entry)}>
      <Heading level={1}>Sign in to Agent Board</Heading>
      <Text as="p" color="secondary">
        Use a user token from your Agent Board administrator. Workload tokens cannot sign in here.
      </Text>
      <form {...stylex.props(styles.form)} onSubmit={submit}>
        <TextInput
          label="User token"
          htmlName="token"
          type="password"
          autoComplete="current-password"
          hasSpellCheck={false}
          value={token}
          onChange={setToken}
          isRequired
          isDisabled={pending}
        />
        {error && <p role="alert">{error}</p>}
        <Button type="submit" label="Sign in" variant="primary" isLoading={pending} />
      </form>
      <AccessEntryLink />
    </main>
  );
}
