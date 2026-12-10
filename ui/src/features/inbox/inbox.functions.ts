import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import { inboxChange, inboxRead } from "./inbox-input";
import { applyInboxChange, loadInbox, verifyInboxScope } from "./inbox.server";

export const verifyOpaqueInboxRead = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxRead.shape.namespace)
  .handler(({ data }) => verifyInboxScope(data));

export const getInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxRead)
  .handler(({ data }) => loadInbox(data));

export const writeInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxChange)
  .handler(({ data }) => applyInboxChange(data));
