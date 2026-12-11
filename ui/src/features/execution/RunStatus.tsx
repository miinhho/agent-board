import { Text } from "@astryxdesign/core/Text";
import { colorVars, radiusVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import { create, props } from "@stylexjs/stylex";
import type { StyleXStyles } from "@stylexjs/stylex";
import { runStateLabel } from "./execution-ui";

const styles = create({
  facts: {
    display: "grid",
    alignItems: "baseline",
    justifyContent: "start",
    gridTemplateColumns: {
      default: "fit-content(55%) minmax(0, max-content)",
      "@container (min-width: 42rem)": "repeat(4, auto)",
    },
    gap: spacingVars["--spacing-2"],
    margin: 0,
  },
  term: { color: colorVars["--color-text-secondary"] },
  value: { margin: 0, fontWeight: 600 },
  status: {
    display: "inline-block",
    borderRadius: radiusVars["--radius-element"],
    paddingInline: spacingVars["--spacing-2"],
  },
  running: {
    backgroundColor: colorVars["--color-info-muted"],
    color: colorVars["--color-on-info-muted"],
  },
  succeeded: {
    backgroundColor: colorVars["--color-success-muted"],
    color: colorVars["--color-on-success-muted"],
  },
  failed: {
    backgroundColor: colorVars["--color-error-muted"],
    color: colorVars["--color-on-error-muted"],
  },
});

const stopLabels: Readonly<Record<string, string | undefined>> = {
  pending: "Confirmation pending",
  confirmed: "Confirmed",
  unconfirmed: "Unconfirmed",
};

type RunStatusProps = { state: string; commandStop?: string };

const outcomeTones: Readonly<Record<string, StyleXStyles | undefined>> = {
  running: styles.running,
  succeeded: styles.succeeded,
  failed: styles.failed,
};

export function RunOutcome({ state }: { state: string }) {
  const tone = outcomeTones[state];
  return (
    <Text weight="semibold" xstyle={tone && [styles.status, tone]}>
      {runStateLabel(state)}
    </Text>
  );
}

export function RunStatus({ state, commandStop }: RunStatusProps) {
  const tone = outcomeTones[state];
  return (
    <dl {...props(styles.facts)}>
      <dt {...props(styles.term)}>Run state</dt>
      <dd {...props(styles.value, tone && styles.status, tone)}>{runStateLabel(state)}</dd>
      {commandStop && (
        <>
          <dt {...props(styles.term)}>Remote command stop</dt>
          <dd {...props(styles.value)}>{stopLabels[commandStop] ?? commandStop}</dd>
        </>
      )}
    </dl>
  );
}
