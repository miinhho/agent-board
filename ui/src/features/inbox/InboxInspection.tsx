import type { inbox } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Fragment, useEffect, useRef } from "react";
import type { ReactNode } from "react";
import type { ApiResult } from "../../server/session.server";
import type { InboxSearch } from "./inbox-input";
import type { DeliveryDetail, InboxPage } from "./inbox.server";
import { InboxLink, InboxProblem, inboxStyles as styles } from "./inbox-ui";

export function InboxInspection({
  search,
  result,
  refresh,
  assignment,
}: {
  search: InboxSearch;
  result: ApiResult<InboxPage>;
  refresh: () => void;
  assignment?: ReactNode;
}) {
  const { namespace, subscriptionId, deliveryId, afterSubscriptionId, afterDeliveryId } = search;
  const subscriptionsPage = { namespace, afterSubscriptionId };
  const deliveriesPage = { ...subscriptionsPage, subscriptionId, afterDeliveryId };
  const view = result.ok ? result.value : undefined;
  const pane = useRef<HTMLElement>(null);
  const previous = useRef(search);

  useEffect(() => {
    const prior = previous.current;
    previous.current = {
      namespace,
      subscriptionId,
      deliveryId,
      afterSubscriptionId,
      afterDeliveryId,
    };
    if (
      prior.namespace !== namespace ||
      (prior.subscriptionId === subscriptionId &&
        prior.deliveryId === deliveryId &&
        prior.afterSubscriptionId === afterSubscriptionId &&
        prior.afterDeliveryId === afterDeliveryId)
    ) {
      return;
    }
    const section = pane.current;
    if (!section) return;
    if (prior.afterSubscriptionId === afterSubscriptionId) {
      const returnId = subscriptionId
        ? !deliveryId &&
          prior.subscriptionId === subscriptionId &&
          prior.afterDeliveryId === afterDeliveryId &&
          prior.deliveryId
        : prior.subscriptionId;
      if (returnId) {
        for (const link of section.querySelectorAll<HTMLAnchorElement>("a[data-inbox-item]")) {
          if (link.dataset.inboxItem === returnId) {
            link.focus();
            return;
          }
        }
      }
    }
    section.focus();
  }, [namespace, subscriptionId, deliveryId, afterSubscriptionId, afterDeliveryId]);

  return (
    <section
      ref={pane}
      tabIndex={-1}
      aria-labelledby="inbox-inspection"
      {...stylex.props(styles.stack)}
    >
      {subscriptionId && (
        <nav aria-label="Inbox inspection path" {...stylex.props(styles.row)}>
          <InboxLink search={subscriptionsPage}>Back to subscriptions</InboxLink>
          {deliveryId && <InboxLink search={deliveriesPage}>Back to deliveries</InboxLink>}
        </nav>
      )}
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={2} id="inbox-inspection" xstyle={styles.wrap}>
          {view?.view === "detail"
            ? deliveryLabel(view.delivery)
            : deliveryId && subscriptionId
              ? "Delivery details"
              : subscriptionId
                ? "Deliveries"
                : "Subscriptions"}
        </Heading>
        {result.ok && <Button label="Refresh inspection" size="sm" onClick={refresh} />}
      </header>
      {subscriptionId && (
        <p {...stylex.props(styles.note, styles.wrap)}>
          Subscription: <code>{subscriptionId}</code>
        </p>
      )}
      {(view?.view === "deliveries" || view?.view === "detail") && (
        <p {...stylex.props(styles.note)}>
          Read-only inspection. Viewing does not claim or acknowledge a delivery.
        </p>
      )}
      {!result.ok ? (
        result.reason === "denied" ? (
          <p role="alert">Inbox inspection requires operator access in this namespace.</p>
        ) : (
          <InboxProblem reason={result.reason} retry={refresh} />
        )
      ) : null}
      {view?.view === "subscriptions" && (
        <>
          {view.subscriptions.length === 0 ? (
            <p>
              {afterSubscriptionId
                ? "No more subscriptions."
                : "No subscriptions in this namespace."}
            </p>
          ) : (
            <InboxTable
              label="Inbox subscriptions"
              columns={["Subscription ID", "Topic", "Assigned workload"]}
            >
              {view.subscriptions.map((item) => (
                <InboxRow
                  key={item.subscriptionId}
                  cells={[
                    <InboxLink
                      key="subscription"
                      search={{ ...subscriptionsPage, subscriptionId: item.subscriptionId }}
                      itemId={item.subscriptionId}
                    >
                      {item.subscriptionId}
                    </InboxLink>,
                    item.topicOmitted ? "Topic omitted (too long)" : item.topic,
                    item.workloadIdOmitted ? "Workload ID omitted (too long)" : item.workloadId,
                  ]}
                />
              ))}
            </InboxTable>
          )}
          {(afterSubscriptionId || view.nextAfterSubscriptionId) && (
            <nav aria-label="Subscription pages" {...stylex.props(styles.row)}>
              {afterSubscriptionId && (
                <InboxLink search={{ namespace }}>First subscriptions page</InboxLink>
              )}
              {view.nextAfterSubscriptionId && (
                <InboxLink
                  search={{ namespace, afterSubscriptionId: view.nextAfterSubscriptionId }}
                >
                  Next subscriptions page
                </InboxLink>
              )}
            </nav>
          )}
          {assignment}
        </>
      )}
      {view?.view === "deliveries" && (
        <>
          {view.deliveries.length === 0 ? (
            <p>
              {afterDeliveryId ? "No more deliveries." : "No deliveries for this subscription."}
            </p>
          ) : (
            <InboxTable label="Inbox deliveries" columns={["Message", "Publisher", "State"]}>
              {view.deliveries.map((item) => (
                <InboxRow
                  key={item.deliveryId}
                  cells={[
                    <InboxLink
                      key="delivery"
                      search={{ ...deliveriesPage, deliveryId: item.deliveryId }}
                      itemId={item.deliveryId}
                    >
                      {deliveryLabel(item)}
                    </InboxLink>,
                    publisher(item),
                    item.state,
                  ]}
                />
              ))}
            </InboxTable>
          )}
          {(afterDeliveryId || view.nextAfterDeliveryId) && (
            <nav aria-label="Delivery pages" {...stylex.props(styles.row)}>
              {afterDeliveryId && (
                <InboxLink search={{ ...subscriptionsPage, subscriptionId }}>
                  First deliveries page
                </InboxLink>
              )}
              {view.nextAfterDeliveryId && (
                <InboxLink
                  search={{ ...deliveriesPage, afterDeliveryId: view.nextAfterDeliveryId }}
                >
                  Next deliveries page
                </InboxLink>
              )}
            </nav>
          )}
        </>
      )}
      {view?.view === "detail" && <DeliveryInspection detail={view} />}
    </section>
  );
}

function deliveryLabel(item: inbox.DeliverySummary) {
  return item.messageIdOmitted ? `Delivery ${item.deliveryId}` : item.messageId;
}

function publisher(item: inbox.DeliverySummary) {
  return item.publisherSubjectIdOmitted
    ? `${item.publisherKind}: publisher ID omitted (too long)`
    : `${item.publisherKind}: ${item.publisherSubjectId}`;
}

function InboxTable({
  label,
  columns,
  children,
}: {
  label: string;
  columns: string[];
  children: ReactNode;
}) {
  return (
    <table aria-label={label} {...stylex.props(styles.table)}>
      <thead>
        <tr>
          {columns.map((column) => (
            <th key={column} scope="col" {...stylex.props(styles.cell)}>
              {column}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>{children}</tbody>
    </table>
  );
}

function InboxRow({ cells }: { cells: ReactNode[] }) {
  const [id, ...values] = cells;
  return (
    <tr>
      <th scope="row" {...stylex.props(styles.cell)}>
        {id}
      </th>
      {values.map((cell, index) => (
        <td key={index} {...stylex.props(styles.cell)}>
          {cell}
        </td>
      ))}
    </tr>
  );
}

function DeliveryInspection({ detail }: { detail: DeliveryDetail }) {
  const { delivery, preview, payloadTruncated, rejectionReason, rejectionReasonOmitted } = detail;
  const facts = [
    ["Delivery ID", delivery.deliveryId],
    ["Message ID", delivery.messageIdOmitted ? "Omitted (too long)" : delivery.messageId],
    ["Publisher", publisher(delivery)],
    ["State", delivery.state],
  ];
  if (rejectionReasonOmitted) facts.push(["Rejection reason", "Omitted (too long)"]);
  else if (rejectionReason) facts.push(["Rejection reason", rejectionReason]);
  return (
    <>
      <section aria-labelledby="inbox-properties" {...stylex.props(styles.group)}>
        <Heading level={3} id="inbox-properties">
          Message properties
        </Heading>
        <dl {...stylex.props(styles.details)}>
          {facts.map(([label, value]) => (
            <Fragment key={label}>
              <dt {...stylex.props(styles.note)}>{label}</dt>
              <dd {...stylex.props(styles.value)}>{value}</dd>
            </Fragment>
          ))}
        </dl>
      </section>
      <section aria-labelledby="inbox-payload" {...stylex.props(styles.group)}>
        <Heading level={3} id="inbox-payload">
          Payload preview
        </Heading>
        {preview.bytes === 0 ? (
          <p>Payload is empty.</p>
        ) : (
          <>
            <p {...stylex.props(styles.note)}>
              {preview.encoding} · {preview.bytes} bytes shown
              {payloadTruncated ? " · Preview truncated" : ""}
            </p>
            {/* oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- Scroll long previews by keyboard. */}
            <pre tabIndex={0} aria-labelledby="inbox-payload" {...stylex.props(styles.code)}>
              {preview.text}
            </pre>
          </>
        )}
      </section>
    </>
  );
}
