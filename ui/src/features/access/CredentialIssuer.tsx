import { Button } from "@astryxdesign/core/Button";
import { HStack, VStack } from "@astryxdesign/core/Stack";
import { Text } from "@astryxdesign/core/Text";
import { TextInput } from "@astryxdesign/core/TextInput";
import { useEffect, useRef, useState, type FormEvent } from "react";
import { z } from "zod";

const utcExpiry = z.iso.datetime();

export function CredentialIssuer({
  disabled,
  issue,
  onClose,
}: {
  disabled: boolean;
  issue: (label: string, expiresAt?: string) => Promise<string | undefined>;
  onClose: () => void;
}) {
  const [label, setLabel] = useState("");
  const [expiresAt, setExpiresAt] = useState("");
  const [invalidLabel, setInvalidLabel] = useState(false);
  const [invalidExpiry, setInvalidExpiry] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [bearer, setBearer] = useState<string>();
  const [copyResult, setCopyResult] = useState<"copied" | "failed">();
  const reveal = useRef<HTMLInputElement>(null);
  const labelField = useRef<HTMLInputElement>(null);
  const dismissed = useRef(false);
  const labelError = "Use a credential label from 1 to 128 bytes.";
  const expiryError = "Enter a UTC timestamp ending in Z.";

  useEffect(() => {
    if (bearer) reveal.current?.focus();
    else if (dismissed.current) {
      dismissed.current = false;
      labelField.current?.focus();
    }
  }, [bearer]);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (disabled || submitting) return;
    const name = label.trim();
    if (!name || new TextEncoder().encode(name).length > 128) {
      setInvalidLabel(true);
      return;
    }
    const expiry = expiresAt.trim();
    if (expiry && !utcExpiry.safeParse(expiry).success) {
      setInvalidExpiry(true);
      return;
    }
    setSubmitting(true);
    try {
      const value = await issue(name, expiry || undefined);
      if (value) {
        setBearer(value);
        setLabel("");
        setExpiresAt("");
      }
    } finally {
      setSubmitting(false);
    }
  }

  if (bearer) {
    return (
      <VStack gap={3}>
        <Text as="p">Copy the new credential now. It will not be shown again.</Text>
        <TextInput
          label="New bearer credential"
          ref={reveal}
          value={bearer}
          isReadOnly
          autoComplete="off"
        />
        <HStack gap={2} wrap="wrap">
          <Button
            label="Copy credential"
            onClick={() => {
              void navigator.clipboard.writeText(bearer).then(
                () => setCopyResult("copied"),
                () => setCopyResult("failed"),
              );
            }}
          />
          <Button
            label="Close credential reveal"
            onClick={() => {
              dismissed.current = true;
              setCopyResult(undefined);
              setBearer(undefined);
              onClose();
            }}
          />
        </HStack>
        {copyResult && (
          <output>
            {copyResult === "copied"
              ? "Credential copied."
              : "Could not copy. Select and copy the value manually."}
          </output>
        )}
      </VStack>
    );
  }

  return (
    <form onSubmit={submit} aria-label="Issue credential">
      <VStack gap={3}>
        <TextInput
          label="Credential label"
          ref={labelField}
          value={label}
          onChange={(next) => {
            setLabel(next);
            setInvalidLabel(false);
          }}
          status={invalidLabel ? { type: "error", message: labelError } : undefined}
          isRequired
          isDisabled={disabled || submitting}
        />
        {invalidLabel && (
          <Text as="p" role="alert">
            {labelError}
          </Text>
        )}
        <TextInput
          label="Expires at (UTC)"
          description="For example, 2030-01-15T17:00:00Z. Leave blank for no expiration."
          value={expiresAt}
          onChange={(next) => {
            setExpiresAt(next);
            setInvalidExpiry(false);
          }}
          isOptional
          isDisabled={disabled || submitting}
          status={invalidExpiry ? { type: "error", message: expiryError } : undefined}
        />
        {invalidExpiry && (
          <Text as="p" role="alert">
            {expiryError}
          </Text>
        )}
        <HStack>
          <Button
            type="submit"
            label="Issue credential"
            isDisabled={disabled}
            isLoading={submitting}
          />
        </HStack>
      </VStack>
    </form>
  );
}
