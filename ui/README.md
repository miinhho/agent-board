# Agent Board console

Use Node.js 24 and npm. From this directory:

```sh
npm --prefix ../sdk/typescript ci
npm --prefix ../sdk/typescript run build
npm ci
npx playwright install chromium
npm run dev
```

Run `npm run storybook` to visually review isolated component states. To check
production routing and assets, open a direct URL against the built Nitro server
and refresh it. To verify a service outcome, use the actual service and relevant
user roles; a Storybook result does not establish either.

## Build and verify

```sh
npm run format:check
npm run lint
npm run typecheck
npm test
npm run build-storybook
npm run build
npm start
```

For service-backed browser tests, install Go, Python 3, OpenSSL, and Chromium
as above. After building the console, run:

```sh
npm run test:e2e
npm run test:e2e -- --grep 'Gateway:'
```

The runner creates its own loopback TLS services and fixture identities. It
does not use a local preview or a deployment. The workspace fixture can
observe stream interruption and model a lost reply, not run or terminate a
real sandbox process.

Set `AGENT_BOARD_ADDRESS` to the gRPC address of any enabled Agent Board
role in the deployment. Sign in with an existing **user** token; workload
tokens cannot sign in. Namespace membership comes from the deployment's
admission policy.

In a split deployment, set `AGENT_BOARD_EXECUTION_ADDRESS`,
`AGENT_BOARD_INBOX_ADDRESS`, and `AGENT_BOARD_WORKSPACE_ADDRESS` to the
addresses of the corresponding roles.
An unset override falls back to `AGENT_BOARD_ADDRESS`. In loopback mode,
all configured gRPC addresses must be literal loopback addresses.

In Inbox, namespace operators can register subscriptions for admitted
workloads and inspect deliveries without claiming or settling them. Any
admitted user can publish in their namespace using their own identity.

Sandbox discovery shows recorded Workspace bindings separately from
provider observations. Deletion requires a complete check of configured
Task references in Execution; this does not prove that no process is
running or that the provider completed cleanup.

Deploy Nitro's `.output/` as a single Node server behind HTTPS. The console
keeps credentials in process memory; restarting the process signs users out.
Use authenticated TLS to Agent Board. For loopback development only, set
`AGENT_BOARD_LOCAL_HTTP=1`, use a literal loopback gRPC address, and bind the
console to loopback (`npm run dev -- --host 127.0.0.1`, or set
`NITRO_HOST=127.0.0.1` for `npm start`).

## Published Gateway MCP tools

The console uses a server-side route map to reach MCP publications. Set
`AGENT_BOARD_MCP_ORIGIN` to the trusted HTTPS Gateway ingress origin, with no
path, and set `AGENT_BOARD_MCP_PATHS` to a JSON object keyed first by namespace
and then by publication ID. Use the paths exposed by the ingress for the
corresponding [`gateway.mcp_paths`](../internal/app/settings.go) entries.
For example:

```sh
export AGENT_BOARD_MCP_ORIGIN=https://gateway.example.com
export AGENT_BOARD_MCP_PATHS='{"blue":{"catalog":"/blue/tools"}}'
```

For local development, `AGENT_BOARD_LOCAL_HTTP=1` also permits an MCP origin
such as `http://127.0.0.1:8081` or `http://[::1]:8081`. Bind the Gateway HTTP
listener to loopback in that setup. The mapped route must respond directly;
the console does not follow redirects or perform OAuth discovery. The console
forwards the signed-in user's bearer token to that route; Gateway still checks
the user's publication and tool permissions. Unmapped publications cannot be
called over MCP from the console.

To check a live deployment, configure a mapped test publication with a
known-good tool and a tool that returns an MCP error result. Start the console
with the environment above, sign in as an admitted user with both tool grants,
open the publication in Gateway, and use its MCP tool list and call actions.
Check the returned aliases and run each tool: the failed tool must show its
returned content as a tool failure. Repeat with a user lacking access and
check that the request is rejected without a tool result.
