import { createServerFn } from "@tanstack/react-start";
import { privateResponse } from "../../server/private-response";
import {
  approvedCardInput,
  configureInput,
  directCall,
  gatewaySearch,
  liveCall,
  publicationScope,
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
  .validator(publicationScope)
  .handler(({ data }) => readPublication(data.namespace, data.publication));

export const runGatewayTool = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(directCall)
  .handler(({ data }) =>
    invokeCapability(data.namespace, data.capability, data.revision, data.argumentsJson),
  );

export const runMcpTool = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(liveCall)
  .handler(({ data }) =>
    invokeLiveTool(data.namespace, data.publication, data.tool, data.argumentsJson),
  );

export const writeGateway = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(configureInput)
  .handler(({ data }) => applyConfiguration(data));

export const registerGatewayA2ACard = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(approvedCardInput)
  .handler(({ data }) => registerA2ACard(data.namespace, data.upstreamId));
