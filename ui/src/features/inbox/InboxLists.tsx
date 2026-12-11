import type { PublicationDeliverySummary, inbox } from "@agent-board/sdk";
import { Text } from "@astryxdesign/core/Text";
import { borderVars, colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import type { ReactNode } from "react";
import type { InboxLocation } from "./inbox-input";
import { deliveryLabel, publisher } from "./inbox-labels";
import { InboxLink, inboxStyles } from "./inbox-ui";

const narrow = "@container (max-width: 40rem)";
const styles = stylex.create({
  availableWidth: { containerType: "inline-size" },
  table: { width: "100%", borderCollapse: "collapse", tableLayout: "fixed" },
  cell: {
    textAlign: "start",
    verticalAlign: "top",
    padding: spacingVars["--spacing-2"],
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
    overflowWrap: "anywhere",
  },
  identityColumn: { width: { default: "46%", [narrow]: "auto" } },
  stateColumn: { width: { default: "8rem", [narrow]: "5rem" } },
  state: { whiteSpace: "nowrap" },
  wideField: { display: { default: "table-cell", [narrow]: "none" } },
  narrowField: { display: { default: "none", [narrow]: "block" } },
  metadata: {
    margin: 0,
    marginBlockStart: spacingVars["--spacing-1"],
    fontVariantNumeric: "tabular-nums",
  },
});

export function InboxPagination({ source, next }: { source: InboxLocation; next: string }) {
  const deliveries = source.subscriptionId !== undefined;
  const cursor = deliveries ? "afterDeliveryId" : "afterSubscriptionId";
  if (!source[cursor] && !next) return null;
  const name = deliveries ? "deliveries" : "subscriptions";
  return (
    <nav
      aria-label={deliveries ? "Delivery pages" : "Subscription pages"}
      {...stylex.props(inboxStyles.row)}
    >
      {source[cursor] && (
        <InboxLink search={{ ...source, [cursor]: undefined }} resetScroll={false}>
          First {name} page
        </InboxLink>
      )}
      {next && (
        <InboxLink search={{ ...source, [cursor]: next }} resetScroll={false}>
          Next {name} page
        </InboxLink>
      )}
    </nav>
  );
}

const tables = {
  subscriptions: {
    name: "Inbox subscriptions",
    columns: ["Subscription ID", "Topic", "Assigned workload"],
  },
  deliveries: { name: "Inbox deliveries", columns: ["Message", "Publisher", "State"] },
  publication: {
    name: "Publication deliveries",
    columns: ["Delivery ID", "Subscription", "Outcome"],
  },
};

function InboxTable({ kind, children }: { kind: keyof typeof tables; children: ReactNode }) {
  const {
    name,
    columns: [identity, detail, state],
  } = tables[kind];
  return (
    <section {...stylex.props(styles.availableWidth)}>
      <table aria-label={name} {...stylex.props(styles.table)}>
        <thead>
          <tr>
            <th scope="col" {...stylex.props(styles.cell, styles.identityColumn)}>
              {identity}
            </th>
            <th scope="col" {...stylex.props(styles.cell, styles.wideField)}>
              {detail}
            </th>
            <th
              scope="col"
              {...stylex.props(
                styles.cell,
                kind === "subscriptions" ? styles.wideField : styles.stateColumn,
              )}
            >
              {state}
            </th>
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </section>
  );
}

function Metadata({
  label,
  value,
  narrowOnly,
}: {
  label: string;
  value: string;
  narrowOnly?: boolean;
}) {
  return (
    <Text
      as="p"
      type="supporting"
      display="block"
      color="secondary"
      xstyle={[styles.metadata, narrowOnly && styles.narrowField]}
    >
      {label}: {value}
    </Text>
  );
}

export function InboxSubscriptions({
  items,
  source,
  empty,
}: {
  items: inbox.SubscriptionSummary[];
  source: InboxLocation;
  empty: string;
}) {
  if (items.length === 0) return <p>{empty}</p>;
  return (
    <InboxTable kind="subscriptions">
      {items.map((item) => {
        const topic = item.topicOmitted ? "Omitted (too long)" : item.topic;
        const workload = item.workloadIdOmitted ? "Omitted (too long)" : item.workloadId;
        return (
          <tr key={item.subscriptionId}>
            <th scope="row" {...stylex.props(styles.cell)}>
              <InboxLink
                search={{ ...source, subscriptionId: item.subscriptionId }}
                itemId={item.subscriptionId}
              >
                {item.subscriptionId}
              </InboxLink>
              <Metadata label="Topic" value={topic} narrowOnly />
              <Metadata label="Assigned workload" value={workload} narrowOnly />
            </th>
            <td {...stylex.props(styles.cell, styles.wideField)}>{topic}</td>
            <td {...stylex.props(styles.cell, styles.wideField)}>{workload}</td>
          </tr>
        );
      })}
    </InboxTable>
  );
}

export function InboxDeliveries({
  items,
  source,
  empty,
}: {
  items: inbox.DeliverySummary[];
  source: InboxLocation;
  empty: string;
}) {
  if (items.length === 0) return <p>{empty}</p>;
  return (
    <InboxTable kind="deliveries">
      {items.map((item) => {
        const subject = publisher(item);
        return (
          <tr key={item.deliveryId}>
            <th scope="row" {...stylex.props(styles.cell)}>
              <InboxLink
                search={{ ...source, deliveryId: item.deliveryId }}
                itemId={item.deliveryId}
              >
                {deliveryLabel(item)}
              </InboxLink>
              {!item.messageIdOmitted && <Metadata label="Delivery ID" value={item.deliveryId} />}
              <Metadata label="Publisher" value={subject} narrowOnly />
            </th>
            <td {...stylex.props(styles.cell, styles.wideField)}>{subject}</td>
            <td {...stylex.props(styles.cell, styles.state)}>
              <Text weight="semibold">{item.state}</Text>
            </td>
          </tr>
        );
      })}
    </InboxTable>
  );
}

export function InboxPublicationDeliveries({
  items,
  source,
  empty,
}: {
  items: PublicationDeliverySummary[];
  source: InboxLocation;
  empty: string;
}) {
  if (items.length === 0) return <p>{empty}</p>;
  return (
    <InboxTable kind="publication">
      {items.map(({ deliveryId, subscriptionId, subscriptionIdOmitted, state }) => {
        const subscription = subscriptionIdOmitted ? "ID omitted" : subscriptionId;
        return (
          <tr key={deliveryId}>
            <th scope="row" {...stylex.props(styles.cell)}>
              {subscriptionIdOmitted ? (
                deliveryId
              ) : (
                <InboxLink search={{ ...source, subscriptionId, deliveryId }} itemId={deliveryId}>
                  {deliveryId}
                </InboxLink>
              )}
              <Metadata label="Subscription" value={subscription} narrowOnly />
            </th>
            <td {...stylex.props(styles.cell, styles.wideField)}>{subscription}</td>
            <td {...stylex.props(styles.cell, styles.state)}>
              <Text weight="semibold">{state}</Text>
            </td>
          </tr>
        );
      })}
    </InboxTable>
  );
}
