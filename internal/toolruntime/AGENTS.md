# Tool runtime

- Bind execution to the operator-approved artifact digest and capability revision, not a file locator or request-supplied binding.
- Do not give WebAssembly guests ambient host or network access. Keep credential attachment and operation authorization in the broker; never pass the credential to the guest.
- A denied host call fails the invocation even if the guest ignores the denial. Check broker response handling on the invocation path, including credential reflection in structured data.
- Preserve the boundary between offline artifact validation, runtime activation, and invocation. Configuration and registration wiring belong in [application composition](../app/AGENTS.md).

## Verify changes

Select tests in `./internal/toolruntime`, including `TestPinnedModuleInstanceLifecycle` for artifact lifecycle or `TestCredentialReflectionBoundaries` for broker response handling. For registration or wiring changes, also run `TestGatewayRuntimeScopedService` in `./internal/app`.
