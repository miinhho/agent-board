import { fn } from "storybook/test";
import preview, { narrowViewport } from "../../../.storybook/preview";
import { StoryRoute } from "../story-fixtures";
import { InboxInspection } from "./InboxInspection";

const namespace = "release-ops";
const subscriptionId = "artifact-attestation-audit";
const meta = preview.meta({
  title: "Inbox/Inspection",
  component: InboxInspection,
  decorators: [
    (Story) => (
      <StoryRoute path="/inbox">
        <Story />
      </StoryRoute>
    ),
  ],
  args: { search: { namespace }, refresh: fn(), onSearch: fn() },
});

export const Subscriptions = meta.story({
  args: {
    result: {
      ok: true,
      value: {
        view: "subscriptions",
        subscriptions: [
          {
            subscriptionId,
            topic: "release.artifacts.ready",
            workloadId: "release-verifier",
            topicOmitted: false,
            workloadIdOmitted: false,
          },
          {
            subscriptionId: "release-audit-reports",
            topic: "release.audit.completed",
            workloadId: "audit-reporter",
            topicOmitted: false,
            workloadIdOmitted: false,
          },
        ],
        nextAfterSubscriptionId: "",
      },
    },
  },
});

const deliveryId = "delivery-artifact-attestation-0184";
const previewText = JSON.stringify(
  {
    event: "release.artifacts.ready",
    release: "promotion-eu-central-2026-12-11-0184",
    artifacts: Array.from(
      { length: 350 },
      (_, index) => `release-artifact-attestation-regional-envelope-${index + 1}`,
    ),
  },
  null,
  2,
).slice(0, 16_384);

export const NarrowRejectedDelivery = meta.story({
  globals: narrowViewport,
  args: {
    search: { namespace, subscriptionId, deliveryId },
    result: {
      ok: true,
      value: {
        view: "detail",
        delivery: {
          deliveryId,
          messageId: "release-promotion-eu-central-artifact-attestation-reconciliation-0184",
          publisherSubjectId: "release-pipeline",
          publisherKind: "workload",
          state: "rejected",
          messageIdOmitted: false,
          publisherSubjectIdOmitted: false,
        },
        rejectionReason: "This release manifest did not include a provenance record.",
        rejectionReasonOmitted: false,
        preview: {
          encoding: "UTF-8",
          text: previewText,
          bytes: new TextEncoder().encode(previewText).length,
        },
        payloadTruncated: true,
      },
    },
  },
});

export const Denied = meta.story({ args: { result: { ok: false, reason: "denied" } } });

export const Unavailable = meta.story({ args: { result: { ok: false, reason: "unavailable" } } });
