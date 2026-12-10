import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import { inboxChange, inboxSearch } from "./inbox-input";
import { applyInboxChange, loadInbox } from "./inbox.server";

export const getInbox = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(inboxSearch)
  .handler(({ data }) => loadInbox(data));

export const writeInbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inboxChange)
  .handler(({ data }) => applyInboxChange(data));
