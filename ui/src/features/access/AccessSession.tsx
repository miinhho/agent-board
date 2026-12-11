import { Button } from "@astryxdesign/core/Button";
import { HStack, VStack } from "@astryxdesign/core/Stack";
import { Text } from "@astryxdesign/core/Text";
import { TextInput } from "@astryxdesign/core/TextInput";
import { useHydrated } from "@tanstack/react-router";
import { useState, type FormEvent } from "react";
import { signInToAccess, signOutOfAccess } from "../auth/session.functions";
import { notifyAccessSessionChanged } from "./access-session-events";

export function AccessSignIn({ refresh }: { refresh: () => Promise<void> }) {
  const hydrated = useHydrated();
  const [token, setToken] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!hydrated || pending) return;
    setPending(true);
    setError("");
    setToken("");
    try {
      const result = await signInToAccess({ data: token });
      if (!result.ok && result.reason === "credential") {
        setError("Enter a valid Access user token.");
      } else if (!result.ok && result.reason !== "not-configured") {
        setError("Access sign-in is unavailable. Try again.");
      } else {
        if (result.ok) notifyAccessSessionChanged();
        await refresh();
      }
    } catch {
      setError("Access sign-in could not be confirmed. Try again.");
    } finally {
      setPending(false);
    }
  }

  return (
    <form aria-label="Sign in to Access" onSubmit={submit}>
      <VStack gap={3}>
        <Text as="p" color="secondary">
          Use a user token from this Access authority. Workbench sign-in is separate.
        </Text>
        <TextInput
          label="Access user token"
          type="password"
          autoComplete="current-password"
          hasSpellCheck={false}
          value={token}
          onChange={setToken}
          width="min(24rem, 100%)"
          isRequired
          isDisabled={!hydrated || pending}
        />
        {error && <p role="alert">{error}</p>}
        <HStack>
          <Button
            type="submit"
            label="Sign in to Access"
            variant="primary"
            isDisabled={!hydrated}
            isLoading={pending}
          />
        </HStack>
      </VStack>
    </form>
  );
}

export function AccessSignOut({
  generation,
  refresh,
}: {
  generation: string;
  refresh: () => Promise<void>;
}) {
  const hydrated = useHydrated();
  const [pending, setPending] = useState(false);
  const [unconfirmed, setUnconfirmed] = useState(false);

  async function signOut() {
    if (!hydrated || pending) return;
    setPending(true);
    setUnconfirmed(false);
    try {
      await signOutOfAccess({ data: generation });
    } catch {
      setUnconfirmed(true);
    } finally {
      notifyAccessSessionChanged();
      await refresh();
      setPending(false);
    }
  }

  return (
    <HStack gap={2} wrap="wrap">
      <Button
        label="Sign out of Access"
        isDisabled={!hydrated}
        isLoading={pending}
        onClick={() => void signOut()}
      />
      {unconfirmed && <p role="alert">Could not confirm Access sign-out.</p>}
    </HStack>
  );
}
