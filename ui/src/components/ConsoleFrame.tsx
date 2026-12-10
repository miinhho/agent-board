import { AppShell } from "@astryxdesign/core/AppShell";
import { Button } from "@astryxdesign/core/Button";
import { MobileNav, MobileNavToggle } from "@astryxdesign/core/MobileNav";
import { Selector } from "@astryxdesign/core/Selector";
import { SideNav, SideNavHeading, SideNavItem, SideNavSection } from "@astryxdesign/core/SideNav";
import { HStack, VStack } from "@astryxdesign/core/Stack";
import { Text } from "@astryxdesign/core/Text";
import { colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { createLink, useNavigate, useRouter } from "@tanstack/react-router";
import { useRef, useState } from "react";
import type { ReactNode } from "react";
import { signOut } from "../features/auth/session.functions";
import { clearInboxQueries } from "../features/inbox/inbox-location";

const areas = [
  { to: "/", label: "Execution" },
  { to: "/gateway", label: "Gateway" },
  { to: "/inbox", label: "Inbox" },
  { to: "/sandbox", label: "Sandbox" },
] as const;

type Area = (typeof areas)[number]["to"];
const Destination = createLink(SideNavItem);
const styles = stylex.create({
  toolbar: {
    paddingBlock: spacingVars["--spacing-2"],
    paddingInline: spacingVars["--spacing-4"],
    borderBlockEnd: `1px solid ${colorVars["--color-border"]}`,
  },
  namespace: { minWidth: 0, maxInlineSize: "100%" },
  content: { maxInlineSize: "68rem", minWidth: 0, marginInline: "auto" },
});

export function ConsoleFrame({
  area,
  user,
  namespace,
  onNamespaceChange,
  confirmSignOut,
  onSignOutUnconfirmed,
  onSignOutFailure,
  children,
}: {
  area: Area;
  user: { subject: string; namespaces: string[] };
  namespace: string | null;
  onNamespaceChange: (namespace: string | null) => void;
  confirmSignOut?: () => boolean;
  onSignOutUnconfirmed?: () => void;
  onSignOutFailure?: () => void;
  children: ReactNode;
}) {
  const router = useRouter();
  const navigate = useNavigate();
  const [signingOut, setSigningOut] = useState(false);
  const [signOutFailed, setSignOutFailed] = useState(false);
  const mobileDrawer = useRef<HTMLDialogElement>(null);
  const mobileToggle = useRef<HTMLButtonElement>(null);

  function closeDrawer(open: boolean) {
    const drawer = mobileDrawer.current;
    if (open || !drawer?.open) return;
    // The drawer has no exit animation. Release modal focus before the next key.
    const restoreOpener = drawer.contains(document.activeElement);
    drawer.close();
    if (restoreOpener) mobileToggle.current?.focus();
  }

  async function finishSignOut() {
    clearInboxQueries();
    router.startIntents.clear();
    router.clearCache();
    await navigate({
      to: "/",
      search: {},
      replace: true,
      ignoreBlocker: confirmSignOut !== undefined,
    });
  }

  async function leave() {
    if (confirmSignOut && !confirmSignOut()) return;
    setSigningOut(true);
    setSignOutFailed(false);
    let revoked = false;
    try {
      await signOut();
      revoked = true;
      await finishSignOut();
      await router.invalidate();
    } catch {
      if (!revoked) onSignOutUnconfirmed?.();
      if (!revoked && onSignOutFailure) {
        await router.invalidate({ sync: true });
        const data = router.state.matches.find((match) => match.routeId === area)?.loaderData;
        const checked = data && typeof data === "object" && "session" in data ? data.session : undefined;
        if (checked?.state === "signed-out") {
          await finishSignOut();
          return;
        }
        // The route decides whether the verified account can use its current scope.
        if (checked?.state === "signed-in" && checked.user.subject === user.subject) {
          onSignOutFailure();
        }
      }
      setSignOutFailed(true);
    } finally {
      setSigningOut(false);
    }
  }

  function destinations() {
    return (
      <SideNavSection title="Console" isHeaderHidden>
        {areas.map(({ to, label }) => (
          <Destination
            key={to}
            to={to}
            search={namespace ? { namespace } : {}}
            label={label}
            isSelected={area === to}
            preload={false}
          />
        ))}
      </SideNavSection>
    );
  }

  return (
    <AppShell
      height="auto"
      variant="section"
      contentPadding={4}
      sideNav={
        <SideNav header={<SideNavHeading heading="Agent Board" />}>{destinations()}</SideNav>
      }
      mobileNav={{
        hasToggle: false,
        onOpenChange: closeDrawer,
        content: (
          <MobileNav ref={mobileDrawer} header="Agent Board">
            {destinations()}
          </MobileNav>
        ),
      }}
      topNav={
        <HStack align="center" justify="between" gap={3} wrap="wrap" xstyle={styles.toolbar}>
          <HStack align="center" gap={2} wrap="wrap" xstyle={styles.namespace}>
            <MobileNavToggle ref={mobileToggle} label="Open console navigation" />
            {user.namespaces.length ? (
              <Selector
                label="Namespace"
                hasClear
                options={user.namespaces}
                value={namespace}
                onChange={onNamespaceChange}
                placeholder="Choose a namespace"
                width="min(12rem, 100%)"
              />
            ) : (
              <Text color="secondary">No namespaces are available to this account.</Text>
            )}
          </HStack>
          <HStack align="center" gap={2} wrap="wrap">
            <Text type="supporting" color="secondary" wordBreak="break-word">
              {user.subject}
            </Text>
            <Button label="Sign out" variant="ghost" isLoading={signingOut} onClick={leave} />
          </HStack>
        </HStack>
      }
    >
      <VStack gap={4} xstyle={styles.content}>
        {signOutFailed && <p role="alert">Sign-out failed. Try again.</p>}
        {children}
      </VStack>
    </AppShell>
  );
}
