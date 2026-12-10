import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import { beginSession, currentUser, endSession } from "../../server/session.server";

export const readSession = createServerFn({ method: "GET" }).handler(() => currentUser());

export const signIn = createServerFn({ method: "POST" })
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

export const signOut = createServerFn({ method: "POST" }).handler(() => endSession());
