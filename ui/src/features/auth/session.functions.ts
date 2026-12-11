import { createIsomorphicFn, createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import {
  accessConfigured,
  beginAccessSession,
  beginSession,
  endAccessSession,
  endSession,
  verifyAccessNavigation,
  verifySession,
} from "../../server/session.server";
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
  .validator(z.string().min(1))
  .handler(({ data }) => endSession(data));

export const readSession = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .handler(() => verifySession());

export const readAccessConfiguration = createIsomorphicFn()
  .server(() => accessConfigured())
  // This is a deployment setting stamped by SSR, not a session or permission.
  .client(() => document.documentElement.hasAttribute("data-board-access-configured"));

export const readAccessNavigation = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .handler(() => verifyAccessNavigation());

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
  .validator(z.string().min(1))
  .handler(({ data }) => endAccessSession(data));
