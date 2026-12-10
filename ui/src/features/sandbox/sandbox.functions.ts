import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import { createAttempt, deleteRequest, inspectRequest, sandboxSearch } from "./sandbox-input";
import { createSandbox, deleteSandbox, loadSandbox, observeSandbox } from "./sandbox.server";

export const getSandbox = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(sandboxSearch)
  .handler(({ data }) => loadSandbox(data));

export const submitSandbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(createAttempt)
  .handler(({ data }) => createSandbox(data));

export const checkSandboxProvider = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(inspectRequest)
  .handler(({ data }) => observeSandbox(data));

export const removeSandbox = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(deleteRequest)
  .handler(({ data }) => deleteSandbox(data));
