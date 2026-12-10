import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import type { InboxLocation } from "./inbox-input";
import type { InboxResult } from "./inbox.server";
import { InboxLink, InboxProblem, inboxStyles as styles } from "./inbox-ui";

const publicationStyles = stylex.create({
  outcome: { whiteSpace: "nowrap" },
});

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
  const { namespace, publicationQuery, afterPublicationDeliveryId } = location;
  const first = { namespace, publicationQuery };
  const page = { ...first, afterPublicationDeliveryId };
  const view = result.ok && result.value.view === "publication" ? result.value : undefined;

  return (
    <section tabIndex={-1} aria-labelledby="inbox-publication" {...stylex.props(styles.stack)}>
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
      {!result.ok &&
        (result.reason === "query-expired" ? (
          <p role="alert">This publication view has expired. Return to Inbox to continue.</p>
        ) : result.reason === "invalid-cursor" ? (
          <section {...stylex.props(styles.row)}>
            <p role="alert">This publication delivery cursor is invalid.</p>
            <InboxLink search={first}>Reset to first page</InboxLink>
          </section>
        ) : result.reason === "not-found" ? (
          <p role="alert">Publication not found in this namespace.</p>
        ) : (
          <InboxProblem reason={result.reason} retry={refresh} />
        ))}
      {view && (
        <>
          <p {...stylex.props(styles.note, styles.wrap)}>
            Publication: <code>{view.messageId}</code>
          </p>
          <p {...stylex.props(styles.note)}>
            These are stored delivery outcomes, not confirmation of processing.
          </p>
          {view.deliveries.length === 0 ? (
            <p>
              {afterPublicationDeliveryId
                ? "No more deliveries."
                : "No recipients for this publication."}
            </p>
          ) : (
            <table aria-label="Publication deliveries" {...stylex.props(styles.table)}>
              <thead>
                <tr>
                  <th scope="col" {...stylex.props(styles.cell)}>
                    Subscription
                  </th>
                  <th scope="col" {...stylex.props(styles.cell)}>
                    Delivery ID
                  </th>
                  <th scope="col" {...stylex.props(styles.cell, publicationStyles.outcome)}>
                    Outcome
                  </th>
                </tr>
              </thead>
              <tbody>
                {view.deliveries.map(
                  ({ deliveryId, subscriptionId, subscriptionIdOmitted, state }) => (
                    <tr key={deliveryId}>
                      <th scope="row" {...stylex.props(styles.cell)}>
                        {subscriptionIdOmitted ? "Subscription ID omitted" : subscriptionId}
                      </th>
                      <td {...stylex.props(styles.cell)}>
                        {subscriptionIdOmitted ? (
                          deliveryId
                        ) : (
                          <InboxLink
                            search={{ ...page, subscriptionId, deliveryId }}
                            itemId={deliveryId}
                          >
                            {deliveryId}
                          </InboxLink>
                        )}
                      </td>
                      <td {...stylex.props(styles.cell, publicationStyles.outcome)}>{state}</td>
                    </tr>
                  ),
                )}
              </tbody>
            </table>
          )}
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
