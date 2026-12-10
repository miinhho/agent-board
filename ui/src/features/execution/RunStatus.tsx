import { create, props } from "@stylexjs/stylex";

const styles = create({
  facts: { display: "flex", flexWrap: "wrap", columnGap: "1rem", rowGap: "0.375rem", margin: 0 },
  fact: { display: "flex", flexWrap: "wrap", alignItems: "baseline", gap: "0.5rem" },
  term: { fontSize: "0.875em" },
  value: { marginInlineStart: 0, fontWeight: 600 },
});

const stopLabels: Readonly<Record<string, string | undefined>> = {
  pending: "Confirmation pending",
  confirmed: "Confirmed",
  unconfirmed: "Unconfirmed",
};

type RunStatusProps = { state: string; commandStop?: string };

export function RunStatus({ state, commandStop }: RunStatusProps) {
  return (
    <dl {...props(styles.facts)}>
      <div {...props(styles.fact)}>
        <dt {...props(styles.term)}>Run state</dt>
        <dd {...props(styles.value)}>{state}</dd>
      </div>
      {commandStop && (
        <div {...props(styles.fact)}>
          <dt {...props(styles.term)}>Remote command stop</dt>
          <dd {...props(styles.value)}>{stopLabels[commandStop] ?? commandStop}</dd>
        </div>
      )}
    </dl>
  );
}
