import { fn } from "storybook/test";
import preview from "../../../.storybook/preview";
import { Problem } from "./gateway-ui";

const meta = preview.meta({ title: "Gateway/Request problem", component: Problem });

export const Denied = meta.story({ args: { reason: "denied" } });

export const Unavailable = meta.story({ args: { reason: "unavailable", retry: fn() } });

export const LiveMcpRouteUnconfigured = meta.story({ args: { reason: "route-unconfigured" } });
