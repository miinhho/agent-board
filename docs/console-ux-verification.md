# Console UX verification

Read the [console design contract](../ui/DESIGN.md) before changing the structure of a task. For new or materially changed journeys, agree on the user goal, visible outcome and relevant constraints before implementing. Record reference source and the actual layout or interaction decision it informs; a product name alone is not a reference.

## Review a change

1. Start from the URL and fixture named in the issue. A reviewer who did not author the screen uses the rendered UI on desktop and at a narrow viewport. Give them the task, not instructions that reveal the intended clicks.
2. Check where the eye goes first, whether the relevant evidence fits, and what remains selected when detail opens or closes. Complete the primary task by keyboard as well as pointer. Check a meaningful unavailable or denied state and whether surrounding work stays available.
3. Report blocking findings with the viewport, URL or story, observed behavior, expected outcome, and a screenshot where it clarifies the issue. Fix and recheck before handing off. Do not mechanically update approved screenshot references to silence a diff.

## Evidence by boundary

| Claim | Evidence |
| --- | --- |
| A component presents an observed state and can be operated | Storybook browser test, including keyboard and accessibility checks where applicable |
| A route and its assets work in production | Run the built Nitro server and open or refresh a direct URL in a browser |
| A caller can finish an operation against Agent Board | Browser exercise with the actual service and distinct test principals; include namespace denial and partial failure when relevant |
| A remote command stopped | Provider observation, not the Run cancellation response; see [service verification](verification.md) |

Start with two review tasks: find an affected Run and determine whether its command stopped; find a tool and distinguish a rejected request from a failed tool response. Do not report these journeys as verified merely because a component story is green.

## Reproduce the live browser journeys

Follow the [console setup](../ui/README.md) to install the SDK, the console,
and Chromium. With Go, Python 3, and OpenSSL on `PATH`, run from `ui/`:

```sh
npm run build
npm run verify:live
```

This starts a production Nitro build and fresh Agent Board services on
loopback, with generated credentials and a temporary TLS CA. It does not
use your deployment or change your system's trust store. The browser checks
Run cancellation, Gateway tool results from an MCP upstream, Inbox delivery
inspection followed by a workload ACK, and Sandbox creation recovery and
deletion. It also checks deep links, session and namespace denial, and that
deletion is blocked when Execution is unavailable or the reviewed Task
references have changed.

The Workspace provider here is a local HTTP fixture. It can confirm command
stream disconnection and simulate lost replies, but does not run a sandbox
program. Use the separate [live OpenSandbox suite](verification.md#live-opensandbox-tests)
to check process termination and waitpoint recovery with a real provider.
