import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import { privateResponse } from "../../server/private-response";
import { verifyA2ARoute } from "./a2a.server";
import {
  approvedCardInput,
  configureInput,
  directCall,
  gatewaySearch,
  gatewayScope,
  liveCall,
  managedPublicationScope,
} from "./gateway-input";
import {
  applyConfiguration,
  invokeCapability,
  invokeLiveTool,
  loadGateway,
  readPublication,
  registerA2ACard,
} from "./gateway.server";

export const getGateway = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(gatewaySearch)
  .handler(({ data }) => loadGateway(data));

export const getManagedPublication = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(managedPublicationScope)
  .handler(({ data }) => readPublication(data.namespace, data.publication, data.subject));

export const runGatewayTool = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(directCall)
  .handler(({ data }) =>
    invokeCapability(
      data.namespace,
      data.capability,
      data.revision,
      data.argumentsJson,
      data.expectedSubject,
    ),
  );

export const runMcpTool = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(liveCall)
  .handler(({ data }) =>
    invokeLiveTool(data.namespace, data.publication, data.tool, data.argumentsJson),
  );

export const runA2AVerification = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(
    gatewayScope.extend({
      path: z.string().startsWith("/").max(4096),
      tag: z
        .string()
        .length(64)
        .regex(/^[a-f0-9]+$/),
    }),
  )
  .handler(({ data }) => verifyA2ARoute(data.namespace, data.path, data.tag));

export const writeGateway = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(configureInput)
  .handler(({ data }) => applyConfiguration(data));

export const registerGatewayA2ACard = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(approvedCardInput)
  .handler(({ data }) => registerA2ACard(data.namespace, data.upstreamId));
