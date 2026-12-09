# Platform

- Keep shared authentication, identity, database, schema initialization, and trace helpers independent of domain components. Helpers enforce their own invariants; domain components decide whether a caller may access a resource.
- Schema initialization must preserve existing data on refusal. Do not silently fall back to a different database after a connection, lock, or schema failure.
- Scope delegation to its intended principal, namespace, resource, and operation. A grant for an approved command must not authorize a raw Workspace command; see `TestCommandDelegationCannotAuthorizeRawWorkspaceCommand` in `auth`.

## Verify changes

Run tests in the changed `./internal/platform` subpackage and its direct callers. Use a real backend for lock or schema behavior, and include an app boundary test for changes to transport authentication or delegation.
