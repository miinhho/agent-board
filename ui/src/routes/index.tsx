import { Button } from "@astryxdesign/core/Button";
import { spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useRef, useState } from "react";
import type { FormEvent } from "react";
import { useRouteRetry } from "../components/use-route-retry";
import { signIn, signOut } from "../features/auth/session.functions";
import { ExecutionConsole } from "../features/execution/ExecutionConsole";
import { getExecution } from "../features/execution/execution.functions";
import { executionSearch } from "../features/execution/execution-search";
import { privateHeaders } from "../server/private-response";

const styles = stylex.create({
  entry: { maxWidth: "32rem", padding: "1.5rem", marginInline: "auto" },
  workbench: { maxWidth: "90rem", padding: spacingVars["--spacing-6"], marginInline: "auto" },
  heading: {
    display: "flex",
    justifyContent: "space-between",
    alignItems: "center",
    gap: "0.75rem",
  },
  form: { display: "grid", gap: "0.625rem", marginBlockStart: "1rem" },
  views: { display: "flex", flexWrap: "wrap", gap: spacingVars["--spacing-4"] },
  context: {
    display: "flex",
    flexWrap: "wrap",
    alignItems: "center",
    gap: spacingVars["--spacing-3"],
    marginBlockStart: spacingVars["--spacing-3"],
  },
  input: { padding: "0.625rem", borderRadius: "0.375rem", border: "1px solid currentColor" },
  error: { marginBlockStart: "0.75rem" },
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
      <p role="alert">The console could not load. Try again.</p>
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
  const tokenField = useRef<HTMLInputElement>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function handleSignIn(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const token = tokenField.current?.value ?? "";
    if (tokenField.current) tokenField.current.value = "";
    setPending(true);
    setError("");
    try {
      const result = await signIn({ data: token });
      if (result.ok) {
        await router.invalidate();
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

  async function handleSignOut() {
    setPending(true);
    setError("");
    try {
      await signOut();
      await navigate({ search: {} });
      router.clearCache();
      await router.invalidate();
    } catch {
      setError("Sign-out failed. Try again.");
    } finally {
      setPending(false);
    }
  }

  const signedIn = session.state === "signed-in";
  const active =
    signedIn && namespace && session.user.namespaces.includes(namespace) ? namespace : "";

  return (
    <main {...stylex.props(active ? styles.workbench : styles.entry)}>
      <header {...stylex.props(styles.heading)}>
        <h1>Agent Board</h1>
        {session.state !== "signed-out" && (
          <Button label="Sign out" variant="ghost" onClick={handleSignOut} isLoading={pending} />
        )}
      </header>
      {session.state === "signed-out" && (
        <form {...stylex.props(styles.form)} onSubmit={handleSignIn}>
          <label htmlFor="user-token">User token</label>
          <input
            {...stylex.props(styles.input)}
            id="user-token"
            type="password"
            ref={tokenField}
            autoComplete="current-password"
            minLength={32}
            maxLength={4096}
            required
          />
          <Button type="submit" label="Sign in" variant="primary" isLoading={pending} />
        </form>
      )}
      {signedIn && (
        <NamespaceAccess
          user={session.user}
          active={active}
          requested={namespace}
          onSelect={(namespace) => void navigate({ search: namespace ? { namespace } : {} })}
        />
      )}
      {active && (
        <nav aria-label="Agent Board views" {...stylex.props(styles.views)}>
          <Link to="/gateway" search={{ namespace: active }} preload={false}>
            Gateway
          </Link>
          <Link to="/inbox" search={{ namespace: active }} preload={false}>
            Inbox
          </Link>
          <Link to="/sandbox" search={{ namespace: active }} preload={false}>
            Sandbox
          </Link>
        </nav>
      )}
      {session.state === "signed-in" && active && (
        <ExecutionConsole
          key={`${session.user.subject}:${active}`}
          namespace={active}
          result={result}
          search={search}
          onSearch={(next) => {
            void navigate({ search: next });
          }}
          onActionNavigate={(next) => {
            if (router.latestLocation.href === origin) void navigate({ search: next });
          }}
          refresh={() => {
            if (router.latestLocation.href === origin) void router.invalidate();
          }}
        />
      )}
      {session.state === "unavailable" && (
        <section {...stylex.props(styles.form)} aria-label="Service unavailable">
          <p role="alert">Agent Board could not verify your session.</p>
          <Button label="Try again" onClick={() => router.invalidate()} />
        </section>
      )}
      {error && (
        <p {...stylex.props(styles.error)} role="alert">
          {error}
        </p>
      )}
    </main>
  );
}

function NamespaceAccess({
  user,
  active,
  requested,
  onSelect,
}: {
  user: { subject: string; namespaces: string[] };
  active: string;
  requested?: string;
  onSelect: (namespace: string) => void;
}) {
  return (
    <section {...stylex.props(active ? styles.context : styles.form)} aria-label="Namespace access">
      <p>
        Signed in as <strong>{user.subject}</strong>
      </p>
      {user.namespaces.length === 0 ? (
        <p>No namespaces are available to this account.</p>
      ) : (
        <>
          <label htmlFor="namespace">Namespace</label>
          <select
            {...stylex.props(styles.input)}
            id="namespace"
            value={active}
            onChange={(event) => onSelect(event.currentTarget.value)}
          >
            <option value="">Select a namespace</option>
            {user.namespaces.map((name) => (
              <option key={name} value={name}>
                {name}
              </option>
            ))}
          </select>
          {requested && !active && <p role="alert">You do not have access to this namespace.</p>}
        </>
      )}
    </section>
  );
}
