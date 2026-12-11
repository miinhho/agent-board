import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { useRef } from "react";
import { useRevealFocusOnResize } from "../../components/use-reveal-focus-on-resize";
import { InboxPublicationDeliveries } from "./InboxLists";
import type { InboxLocation } from "./inbox-input";
import type { InboxResult } from "./inbox.server";
import { InboxLink, InboxProblem, inboxStyles as styles } from "./inbox-ui";

function PublicationProblem({
  reason,
  first,
  refresh,
}: {
  reason: Extract<InboxResult, { ok: false }>["reason"];
  first: InboxLocation;
  refresh: () => void;
}) {
  switch (reason) {
    case "query-expired":
      return <p role="alert">This publication view has expired. Return to Inbox to continue.</p>;
    case "invalid-cursor":
      return (
        <section {...stylex.props(styles.row)}>
          <p role="alert">This publication delivery cursor is invalid.</p>
          <InboxLink search={first}>Reset to first page</InboxLink>
        </section>
      );
    case "not-found":
      return <p role="alert">Publication not found in this namespace.</p>;
    default:
      return <InboxProblem reason={reason} retry={refresh} />;
  }
}

export function InboxPublication({
  location,
  origin,
  result,
  refresh,
}: {
  location: InboxLocation;
  origin: InboxLocation;
  result: InboxResult;
  refresh: () => void;
}) {
  const pane = useRef<HTMLElement>(null);
  useRevealFocusOnResize(pane, "a[data-inbox-item], #inbox-publication");
  const { namespace, publicationQuery, afterPublicationDeliveryId } = location;
  const first = { namespace, publicationQuery };
  const page = { ...first, afterPublicationDeliveryId };
  const view = result.ok && result.value.view === "publication" ? result.value : undefined;

  return (
    <section
      ref={pane}
      tabIndex={-1}
      aria-labelledby="inbox-publication"
      {...stylex.props(styles.stack)}
    >
      <nav aria-label="Publication inspection path">
        <InboxLink search={origin} resetScroll={false}>
          Back to Inbox
        </InboxLink>
      </nav>
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={2} id="inbox-publication" tabIndex={-1}>
          Observed deliveries
        </Heading>
        {view && <Button size="sm" label="Refresh deliveries" onClick={refresh} />}
      </header>
      {!result.ok && <PublicationProblem reason={result.reason} first={first} refresh={refresh} />}
      {view && (
        <>
          <p {...stylex.props(styles.note, styles.wrap)}>
            Publication: <code>{view.messageId}</code>
          </p>
          <p {...stylex.props(styles.note)}>
            These are stored delivery outcomes, not confirmation of processing.
          </p>
          <InboxPublicationDeliveries
            items={view.deliveries}
            source={page}
            empty={
              afterPublicationDeliveryId
                ? "No more deliveries."
                : "No recipients for this publication."
            }
          />
          {(afterPublicationDeliveryId || view.nextAfterDeliveryId) && (
            <nav aria-label="Publication delivery pages" {...stylex.props(styles.row)}>
              {afterPublicationDeliveryId && (
                <InboxLink search={first}>First publication page</InboxLink>
              )}
              {view.nextAfterDeliveryId && (
                <InboxLink
                  search={{ ...first, afterPublicationDeliveryId: view.nextAfterDeliveryId }}
                >
                  Next publication page
                </InboxLink>
              )}
            </nav>
          )}
        </>
      )}
    </section>
  );
}
