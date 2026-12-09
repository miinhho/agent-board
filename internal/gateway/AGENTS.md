# Gateway

- Keep registry and grant decisions in Gateway. Publication or discovery does not authorize invocation. Check live eligibility before validating inputs to unavailable routes and recheck authorization before upstream dispatch.
- Keep MCP and A2A wire adaptation at their respective HTTP edges. Preserve the canonical invocation result for non-HTTP callers. Do not continue multi-round MCP calls on the single-round route.
- When registering a command or WebAssembly capability, coordinate the boundary with [application composition](../app/AGENTS.md) and the relevant [Workspace](../workspace/AGENTS.md) or [tool runtime](../toolruntime/AGENTS.md) guide.

## Verify changes

Select tests in `./internal/gateway`, `./internal/gateway/mcphttp`, or `./internal/gateway/a2ahttp` as applicable, plus app callers when wiring changes. Test rejection without upstream dispatch and inspect the actual wire response for supported protocol versions when changing an HTTP edge.
