import { Text } from "@astryxdesign/core/Text";
import { VStack } from "@astryxdesign/core/Stack";
import { colorVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link, useRouterState } from "@tanstack/react-router";
import { createContext, useContext, useEffect, useState, type ReactNode } from "react";
import { readAccessNavigation } from "../auth/session.functions";
import type { AccessEntryState } from "./access-return";
import { observeTabReturn } from "./observe-tab-return";

const AccessNavigation = createContext<AccessState>("not-configured");
type AccessState = Awaited<ReturnType<typeof readAccessNavigation>> | "pending";

const styles = stylex.create({ link: { color: colorVars["--color-text-accent"] } });

export function AccessNavigationProvider({
  configured,
  children,
}: {
  configured: boolean;
  children: ReactNode;
}) {
  const { key, pathname } = useRouterState({
    select: ({ location }) => ({ key: location.state.__TSR_key, pathname: location.pathname }),
    structuralSharing: true,
  });
  const [check, setCheck] = useState<{ key: typeof key; state: AccessState }>();
  useEffect(() => {
    if (!configured || pathname === "/admin/access") return;
    let request: AbortController | undefined;
    function refresh() {
      request?.abort();
      const next = new AbortController();
      request = next;
      setCheck({ key, state: "pending" });
      void readAccessNavigation({ signal: next.signal }).then(
        (state) => {
          if (!next.signal.aborted) setCheck({ key, state });
        },
        () => {
          if (!next.signal.aborted) setCheck({ key, state: "unavailable" });
        },
      );
    }
    refresh();
    const stop = observeTabReturn(refresh);
    return () => {
      stop();
      request?.abort();
    };
  }, [configured, key, pathname]);

  const state = !configured
    ? "not-configured"
    : check?.key === key && check
      ? check.state
      : "pending";
  return <AccessNavigation.Provider value={state}>{children}</AccessNavigation.Provider>;
}

export function useAccessNavigation() {
  return useContext(AccessNavigation);
}

export function AccessEntryLink({ state }: { state?: () => AccessEntryState }) {
  const access = useAccessNavigation();
  if (access === "not-configured") return null;
  return (
    <VStack gap={1}>
      <Link
        to="/admin/access"
        search={{}}
        state={state}
        preload={false}
        {...stylex.props(styles.link)}
      >
        {access === "signed-out" ? "Sign in to Access" : "Open Access"}
      </Link>
      {access === "unavailable" && (
        <Text as="p" color="secondary">
          Access is unavailable.
        </Text>
      )}
    </VStack>
  );
}
