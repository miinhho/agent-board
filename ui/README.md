# Agent Board console

Use Node.js 24 and npm. From this directory:

```sh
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

Deploy the Nitro `.output/` directory as a Node server; the SPA uses the
server for its routes and can use same-origin server functions.
