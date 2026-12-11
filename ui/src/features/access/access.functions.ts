import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import { accessSearch, changeIntent, receiptIntent } from "./access-input";
import { checkAccess, loadAccess, writeAccess } from "./access.server";

export const getAccess = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(accessSearch)
  .handler(({ data }) => loadAccess(data));

export const changeAccess = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(changeIntent)
  .handler(({ data }) => writeAccess(data));

export const getAccessOutcome = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(receiptIntent)
  .handler(({ data }) => checkAccess(data));
