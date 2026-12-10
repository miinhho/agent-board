import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import { beginSession, endSession, verifySession } from "../../server/session.server";
import { privateResponse } from "../../server/private-response";

export const signIn = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(
    z
      .string()
      .min(32)
      .max(4096)
      .regex(/^[\x21-\x7e]+$/),
  )
  .handler(async ({ data }) => {
    try {
      return await beginSession(data);
    } catch {
      return { ok: false, reason: "unavailable" } as const;
    }
  });

export const signOut = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(z.string().min(1))
  .handler(({ data }) => endSession(data));

export const readSession = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .handler(() => verifySession());
