import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import { inboxChange, inboxRead } from "./inbox-input";
import { applyInboxChange, loadInbox } from "./inbox.server";

export const getInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxRead)
  .handler(({ data }) => loadInbox(data));

export const writeInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxChange)
  .handler(({ data }) => applyInboxChange(data));
