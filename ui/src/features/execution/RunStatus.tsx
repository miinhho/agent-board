import { create, props } from "@stylexjs/stylex";

const styles = create({
  facts: { display: "flex", flexWrap: "wrap", columnGap: "1rem", rowGap: "0.375rem", margin: 0 },
  term: { fontSize: "0.875em" },
  value: { marginInlineStart: 0, fontWeight: 600 },
});

const stopLabels = {
  pending: "Confirmation pending",
  confirmed: "Confirmed",
  unconfirmed: "Unconfirmed",
} as const;

type RunStatusProps = { state: string; commandStop?: keyof typeof stopLabels | "" };

export function RunStatus({ state, commandStop }: RunStatusProps) {
  return (
    <dl {...props(styles.facts)}>
      <dt {...props(styles.term)}>Run state</dt>
      <dd {...props(styles.value)}>{state}</dd>
      {commandStop && (
        <>
          <dt {...props(styles.term)}>Remote command stop</dt>
          <dd {...props(styles.value)}>{stopLabels[commandStop]}</dd>
        </>
      )}
    </dl>
  );
}
