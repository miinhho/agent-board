import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import { inboxRead, inboxWorkloadRequest, inboxWrite } from "./inbox-input";
import { applyInboxChange, listInboxWorkloads, loadInbox, verifyInboxScope } from "./inbox.server";

export const verifyOpaqueInboxRead = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxRead.shape.namespace)
  .handler(({ data }) => verifyInboxScope(data));

export const getInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxRead)
  .handler(({ data }) => loadInbox(data));

export const getInboxWorkloads = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxWorkloadRequest)
  .handler(({ data }) => listInboxWorkloads(data));

export const writeInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxWrite)
  .handler(({ data }) => applyInboxChange(data));
