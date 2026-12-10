import { createMiddleware } from "@tanstack/react-start";
import { setResponseHeader } from "@tanstack/react-start/server";

export const privateHeaders = { "Cache-Control": "private, no-store" };

export const privateResponse = createMiddleware({ type: "function" }).server(({ next }) => {
  setResponseHeader("Cache-Control", privateHeaders["Cache-Control"]);
  return next();
});
