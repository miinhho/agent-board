import { Button } from "@astryxdesign/core/Button";
import { Text } from "@astryxdesign/core/Text";
import { colorVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link, useRouter } from "@tanstack/react-router";
import { useState } from "react";
import { readSession } from "../auth/session.functions";
import { returnToWorkbench, type AccessEntryState } from "./access-return";

const styles = stylex.create({ link: { color: colorVars["--color-text-accent"] } });

export function AccessReturn({
  origin,
  onOriginLost,
}: {
  origin: AccessEntryState["workbenchOrigin"];
  onOriginLost: () => void;
}) {
  const router = useRouter();
  const [pending, setPending] = useState(false);
  const [unavailable, setUnavailable] = useState(false);

  async function back() {
    if (!origin || pending) return;
    const entry = router.state.location.state.__TSR_key;
    setPending(true);
    setUnavailable(false);
    try {
      const session = await readSession();
      if (router.latestLocation.state.__TSR_key !== entry) return;
      if (session.state === "unavailable") setUnavailable(true);
      else if (session.state === "signed-in" && session.generation === origin.generation) {
        await returnToWorkbench(router, origin);
      } else {
        onOriginLost();
        await router.navigate({ to: "/", search: {} });
      }
    } catch {
      setUnavailable(true);
    } finally {
      setPending(false);
    }
  }

  return (
    <>
      {origin && (
        <Button
          label="Back to Workbench"
          variant="ghost"
          isLoading={pending}
          onClick={() => void back()}
        />
      )}
      {unavailable && (
        <Text as="p" role="alert">
          Workbench could not verify your session. Try again.
        </Text>
      )}
      {(!origin || unavailable) && (
        <Link to="/" search={{}} preload={false} {...stylex.props(styles.link)}>
          Agent Board
        </Link>
      )}
    </>
  );
}
