# Application composition

- Keep Uber Fx and role wiring here. Pass dependencies to components through ordinary constructors. Do not initialize an adapter owned by a disabled role.
- Keep configuration validation shared by startup and the offline check. The offline check may validate local inputs, but must not bind listeners, open databases, or dial peers or providers.
- Changes to transport auth, delegation, or role wiring must preserve namespace and resource authorization in both co-located and split-role deployments. Keep domain authorization in the owning component, not only in this wiring.

## Verify changes

Run focused tests in `./internal/app`, `./internal/app/integration`, and the affected component. For role or auth changes, start with `TestNamespaceAdmissionAcrossRPCAndHTTP`; for split peer wiring, use the [TLS checks](../../docs/verification.md#split-role-tls).
