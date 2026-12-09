# SDKs

- Keep Go, Python, TypeScript, and Rust aligned on shared public behavior. Use the [protocol definitions](../api/) for wire contracts and each SDK's public entry points for its language API. Do not patch generated bindings by hand.
- Preserve explicit namespace selection, error classification, and lifecycle semantics. A local wait timeout or client close does not cancel a remote Run. Do not hide protocol errors to make SDK behavior appear uniform.
- For wire changes, coordinate with the owning server component. For package changes, verify what an installed consumer can import and call, not just what builds from the source tree.

## Verify changes

Use the affected language's commands and versions in [SDK CI](../.github/workflows/sdk.yml). Run focused source checks; for public API, wire, or packaging changes, also run the relevant installed-package consumer check. The [verification guide](../docs/verification.md#sdk-consumers) explains what its service fixture proves.

For changed schemas, generate Go bindings through [Core CI's Buf commands](../.github/workflows/ci.yml), Python bindings with [`generate.py`](python/generate.py), TypeScript bindings with `npm run generate` from [`sdk/typescript`](typescript/package.json), and Rust bindings with the [codegen crate](rust/codegen/Cargo.toml), as applicable. Do not treat a passing Go generation check as proof that another SDK is up to date.
