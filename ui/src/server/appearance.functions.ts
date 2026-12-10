import { createIsomorphicFn } from "@tanstack/react-start";
import { getCookie } from "@tanstack/react-start/server";
import { appearanceCookie, parseAppearance } from "../appearance";

export const readAppearance = createIsomorphicFn()
  .server(() => parseAppearance(getCookie(appearanceCookie)))
  .client(() => {
    for (const cookie of document.cookie.split(";")) {
      const [name, value] = cookie.trim().split("=", 2);
      if (name === appearanceCookie) return parseAppearance(value);
    }
    return "system";
  });
