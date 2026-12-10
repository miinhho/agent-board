import { Button } from "@astryxdesign/core/Button";
import * as stylex from "@stylexjs/stylex";
import { createFileRoute, useRouter } from "@tanstack/react-router";
import { useRef, useState } from "react";
import type { FormEvent } from "react";
import { z } from "zod";
import { readSession, signIn, signOut } from "../features/auth/session.functions";

const styles = stylex.create({
  entry: { maxWidth: "32rem", padding: "1.5rem", marginInline: "auto" },
  heading: {
    display: "flex",
    justifyContent: "space-between",
    alignItems: "center",
    gap: "0.75rem",
  },
  form: { display: "grid", gap: "0.625rem", marginBlockStart: "1rem" },
  input: { padding: "0.625rem", borderRadius: "0.375rem", border: "1px solid currentColor" },
  error: { marginBlockStart: "0.75rem" },
});

export const Route = createFileRoute("/")({
  validateSearch: z.object({ namespace: z.string().max(63).optional().catch(undefined) }),
  loader: () => readSession(),
  component: Home,
});

function Home() {
  const session = Route.useLoaderData();
  const { namespace } = Route.useSearch();
  const navigate = Route.useNavigate();
  const router = useRouter();
  const { queryClient } = Route.useRouteContext();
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
        queryClient.clear();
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
      queryClient.clear();
      await navigate({ search: {} });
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
    <main {...stylex.props(styles.entry)}>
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
        <section {...stylex.props(styles.form)} aria-label="Namespace access">
          <p>
            Signed in as <strong>{session.user.subject}</strong>
          </p>
          {session.user.namespaces.length > 0 ? (
            <>
              <label htmlFor="namespace">Namespace</label>
              <select
                {...stylex.props(styles.input)}
                id="namespace"
                value={active}
                onChange={(event) => {
                  const namespace = event.currentTarget.value;
                  void navigate({ search: namespace ? { namespace } : {} });
                }}
              >
                <option value="">Select a namespace</option>
                {session.user.namespaces.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>
              {namespace && !active && (
                <p role="alert">You do not have access to this namespace.</p>
              )}
            </>
          ) : (
            <p>No namespaces are available to this account.</p>
          )}
        </section>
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
