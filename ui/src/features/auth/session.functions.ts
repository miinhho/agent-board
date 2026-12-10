import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import { beginAccessSession, beginSession, endAccessSession, endSession } from "../../server/session.server";
import { privateResponse } from "../../server/private-response";

const userToken = z
  .string()
  .min(32)
  .max(4096)
  .regex(/^[\x21-\x7e]+$/);

export const signIn = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(userToken)
  .handler(async ({ data }) => {
    try {
      return await beginSession(data);
    } catch {
      return { ok: false, reason: "unavailable" } as const;
    }
  });

export const signOut = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .handler(() => endSession());

export const signInToAccess = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(userToken)
  .handler(async ({ data }) => {
    try {
      return await beginAccessSession(data);
    } catch {
      return { ok: false, reason: "unavailable" } as const;
    }
  });

export const signOutOfAccess = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .handler(() => endAccessSession());
