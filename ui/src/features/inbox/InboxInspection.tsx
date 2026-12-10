import type { inbox } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { Fragment, useEffect, useRef, useState } from "react";
import type { ReactNode } from "react";
import { deliveryOutcomes, inboxSearch } from "./inbox-input";
import type { InboxLocation, InboxSearch } from "./inbox-input";
import { readInboxFilter, restoreInboxSearch, showInboxFilter } from "./inbox-location";
import type { DeliveryDetail, InboxResult } from "./inbox.server";
import { InboxLink, InboxProblem, inboxStyles as styles } from "./inbox-ui";

export function InboxInspection({
  search: location,
  generation,
  result,
  onSearch,
  refresh,
  assignment,
}: {
  search: InboxLocation;
  generation?: string;
  onSearch: (search: InboxLocation) => void;
  result: InboxResult;
  refresh: () => void;
  assignment?: ReactNode;
}) {
  const expired = !result.ok && result.reason === "query-expired";
  const search = (!expired && restoreInboxSearch(location, generation)) || location;
  const { namespace, subscriptionId, deliveryId, afterSubscriptionId, afterDeliveryId } = search;
  const { filterSubscriptionId, topic, messageId, state } = search;
  const subscriptionsPage = {
    namespace,
    filterSubscriptionId: location.filterSubscriptionId,
    topic: location.topic,
    subscriptionQuery: location.subscriptionQuery,
    afterSubscriptionId,
  };
  const deliveriesPage = {
    ...subscriptionsPage,
    subscriptionId,
    messageId: location.messageId,
    deliveryQuery: location.deliveryQuery,
    state,
    afterDeliveryId,
  };
  const firstSubscriptionsPage = { ...subscriptionsPage, afterSubscriptionId: undefined };
  const firstDeliveriesPage = { ...deliveriesPage, afterDeliveryId: undefined };
  const invalidCursor = !result.ok && result.reason === "invalid-cursor";
  const view = result.ok ? result.value : undefined;
  const pane = useRef<HTMLElement>(null);
  const previous = useRef(search);

  useEffect(() => {
    const prior = previous.current;
    previous.current = search;
    const { namespace, subscriptionId, deliveryId, afterSubscriptionId, afterDeliveryId } = search;
    const { filterSubscriptionId, topic, messageId, state } = search;
    if (prior.namespace !== namespace) return;
    const sameSubscriptions =
      prior.filterSubscriptionId === filterSubscriptionId &&
      prior.topic === topic &&
      prior.afterSubscriptionId === afterSubscriptionId;
    const sameDeliveries =
      prior.subscriptionId === subscriptionId &&
      prior.messageId === messageId &&
      prior.state === state &&
      prior.afterDeliveryId === afterDeliveryId;
    if (sameSubscriptions && sameDeliveries && prior.deliveryId === deliveryId) {
      return;
    }
    const section = pane.current;
    if (!section) return;
    if (sameSubscriptions) {
      const returnId = subscriptionId
        ? !deliveryId && sameDeliveries && prior.deliveryId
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
  }, [search]);

  return (
    <section
      ref={pane}
      tabIndex={-1}
      aria-labelledby="inbox-inspection"
      {...stylex.props(styles.stack)}
    >
      {subscriptionId && (
        <nav aria-label="Inbox inspection path" {...stylex.props(styles.row)}>
          {/* These return links let focus restoration scroll the exact row into view. */}
          <InboxLink search={subscriptionsPage} resetScroll={false}>
            Back to subscriptions
          </InboxLink>
          {deliveryId && (
            <InboxLink search={deliveriesPage} resetScroll={false}>
              Back to deliveries
            </InboxLink>
          )}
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
      {(!subscriptionId || !deliveryId) &&
        (result.ok || invalidCursor || expired || result.reason === "unavailable") && (
          <InboxFilters
            key={JSON.stringify([expired, subscriptionId ? deliveriesPage : subscriptionsPage])}
            page={subscriptionId ? deliveriesPage : subscriptionsPage}
            filters={search}
            expired={expired}
            onSearch={onSearch}
          />
        )}
      {!result.ok ? (
        result.reason === "denied" ? (
          <p role="alert">Inbox inspection requires operator access in this namespace.</p>
        ) : result.reason === "invalid-cursor" ? (
          <section {...stylex.props(styles.row)}>
            <p role="alert">This Inbox page cursor is invalid.</p>
            <InboxLink search={subscriptionId ? firstDeliveriesPage : firstSubscriptionsPage}>
              Reset to first page
            </InboxLink>
          </section>
        ) : result.reason === "query-expired" ? (
          <p role="alert">
            This Inbox search has expired.{" "}
            {deliveryId
              ? "Go back to deliveries and enter the filters again."
              : "Enter the filters again."}
          </p>
        ) : (
          <InboxProblem reason={result.reason} retry={refresh} />
        )
      ) : null}
      {!expired && (location.subscriptionQuery || location.deliveryQuery) && (
        <p {...stylex.props(styles.note)}>
          Long filters are kept only in this page. Reloading or opening the link in a new tab will
          not recover them.
        </p>
      )}
      {view?.view === "subscriptions" && (
        <>
          {view.subscriptions.length === 0 ? (
            <p>
              {afterSubscriptionId
                ? "No more subscriptions."
                : filterSubscriptionId || topic
                  ? "No subscriptions match these filters."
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
                <InboxLink search={firstSubscriptionsPage}>First subscriptions page</InboxLink>
              )}
              {view.nextAfterSubscriptionId && (
                <InboxLink
                  search={{
                    ...subscriptionsPage,
                    afterSubscriptionId: view.nextAfterSubscriptionId,
                  }}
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
              {afterDeliveryId
                ? "No more deliveries."
                : messageId || state
                  ? "No deliveries match these filters."
                  : "No deliveries for this subscription."}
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
                <InboxLink search={firstDeliveriesPage}>First deliveries page</InboxLink>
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

const outcomeOptions = [
  { value: "any", label: "Any outcome" },
  ...deliveryOutcomes.map((value) => ({ value, label: value })),
];

const exactFilterHelp =
  "Use \\n for a line break, \\r for a carriage return, and \\\\ for a backslash.";

function InboxFilters({
  page,
  filters,
  expired,
  onSearch,
}: {
  page: InboxLocation;
  filters: InboxSearch;
  expired: boolean;
  onSearch: (search: InboxLocation) => void;
}) {
  const deliveries = Boolean(page.subscriptionId);
  const [id, setId] = useState(
    showInboxFilter(deliveries ? filters.messageId : filters.filterSubscriptionId),
  );
  const [topic, setTopic] = useState(showInboxFilter(filters.topic));
  const [outcome, setOutcome] = useState<string>(filters.state ?? "any");
  const [invalidId, setInvalidId] = useState(false);

  return (
    <form
      aria-label={deliveries ? "Filter deliveries" : "Filter subscriptions"}
      {...stylex.props(styles.form)}
      onSubmit={(event) => {
        event.preventDefault();
        const exactId = readInboxFilter(id);
        const next = inboxSearch.parse(
          deliveries
            ? { messageId: exactId || undefined, state: outcome }
            : {
                filterSubscriptionId: exactId || undefined,
                topic: readInboxFilter(topic) || undefined,
              },
        );
        if (!deliveries && exactId && !next.filterSubscriptionId) {
          setInvalidId(true);
          return;
        }
        const changed = deliveries
          ? next.messageId !== filters.messageId || next.state !== filters.state
          : next.filterSubscriptionId !== filters.filterSubscriptionId ||
            next.topic !== filters.topic;
        if (changed || expired) {
          onSearch(
            deliveries
              ? {
                  ...page,
                  messageId: next.messageId,
                  state: next.state,
                  deliveryQuery: undefined,
                  subscriptionQuery: expired ? undefined : page.subscriptionQuery,
                  afterDeliveryId: undefined,
                }
              : {
                  ...page,
                  filterSubscriptionId: next.filterSubscriptionId,
                  topic: next.topic,
                  subscriptionQuery: undefined,
                  afterSubscriptionId: undefined,
                },
          );
        }
      }}
    >
      <p {...stylex.props(styles.note)}>
        {deliveries
          ? "Message IDs match exactly. Outcome is the stored delivery state."
          : "Subscription IDs and topics match exactly."}
      </p>
      <TextInput
        label={deliveries ? "Message ID" : "Subscription ID"}
        description={exactFilterHelp}
        value={id}
        onChange={(value) => {
          setId(value);
          setInvalidId(false);
        }}
        hasSpellCheck={false}
        autoComplete="off"
        status={
          invalidId
            ? { type: "error", message: "Subscription ID must be at most 1,024 UTF-8 bytes." }
            : undefined
        }
      />
      {deliveries ? (
        <Selector
          label="Stored outcome"
          options={outcomeOptions}
          value={outcome}
          placement="below"
          onChange={(value) => setOutcome(value ?? "any")}
        />
      ) : (
        <TextInput
          label="Topic"
          description={exactFilterHelp}
          value={topic}
          onChange={setTopic}
          hasSpellCheck={false}
          autoComplete="off"
        />
      )}
      <p {...stylex.props(styles.row)}>
        <Button type="submit" label={deliveries ? "Search deliveries" : "Search subscriptions"} />
      </p>
    </form>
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
