import { useEffect, useRef } from "react";
import { inboxLocation } from "./inbox-input";
import type { InboxLocation } from "./inbox-input";
import { publicationOrigin, stringifyConsoleSearch } from "./inbox-location";

export function useInboxReceiptFocus(location: InboxLocation, generation: string) {
  const previous = useRef<InboxLocation>(undefined);
  useEffect(() => {
    const prior = previous.current;
    previous.current = location;
    const { namespace, publicationQuery, afterPublicationDeliveryId, deliveryId } = location;
    if (prior && prior.namespace !== namespace) return;
    if (publicationQuery !== undefined && !deliveryId) {
      const heading = document.getElementById("inbox-publication");
      const samePage =
        prior?.publicationQuery === publicationQuery &&
        prior.afterPublicationDeliveryId === afterPublicationDeliveryId;
      if (samePage && prior.deliveryId) {
        focusReceiptLink(heading, prior.deliveryId);
      } else if (!samePage) {
        heading?.closest("section")?.focus();
      }
      return;
    }
    if (publicationQuery || !prior?.publicationQuery || prior.deliveryId) return;
    const origin = publicationOrigin(prior, generation);
    const destination = inboxLocation.parse(origin ?? { namespace });
    if (stringifyConsoleSearch(destination) === stringifyConsoleSearch(location)) {
      focusReceiptLink(
        document.getElementById("inbox-publishing"),
        origin && prior.publicationQuery,
      );
    }
  }, [generation, location]);
}

function focusReceiptLink(heading: HTMLElement | null, id: string | undefined) {
  if (heading && id) {
    const links = heading
      .closest("section")
      ?.querySelectorAll<HTMLAnchorElement>("a[data-inbox-item]");
    for (const link of links ?? []) {
      if (link.dataset.inboxItem !== id) continue;
      link.focus();
      if (document.activeElement === link) return;
    }
  }
  heading?.focus();
}
