# Agent Board console

Use Node.js 24 and npm. From this directory:

```sh
npm --prefix ../sdk/typescript ci
npm --prefix ../sdk/typescript run build
npm ci
npx playwright install chromium
npm run dev
```

Run `npm run storybook` to open the component catalog. See the
[console verification guide](../docs/console-ux-verification.md) for
the browser review procedure.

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

Set `AGENT_BOARD_ADDRESS` to the gRPC address of any enabled Agent Board
role in the deployment. Sign in with an existing **user** token; workload
tokens cannot sign in. Namespace membership comes from the deployment's
admission policy.

The Execution view uses `AGENT_BOARD_EXECUTION_ADDRESS` when set; in a split
deployment, point it at the Execution role. If unset, the view uses
`AGENT_BOARD_ADDRESS`. In loopback mode, both addresses must be literal loopback
addresses.

Deploy Nitro's `.output/` as a single Node server behind HTTPS. The console
keeps credentials in process memory; restarting the process signs users out.
Use authenticated TLS to Agent Board. For loopback development only, set
`AGENT_BOARD_LOCAL_HTTP=1`, use a literal loopback gRPC address, and bind the
console to loopback (`npm run dev -- --host 127.0.0.1`, or set
`NITRO_HOST=127.0.0.1` for `npm start`).
