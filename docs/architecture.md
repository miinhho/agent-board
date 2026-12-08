# Architecture

## Deployment is a sizing decision

Use one process when the components can scale and be operated together. Split
them when one component needs independent scaling or isolation. The choice
changes the deployment boundary, not who is allowed to act on a resource.
See the [shared trust and ownership rules](../AGENTS.md) when changing a binding.

## Recovery is re-entry, not a process snapshot

Use a checkpoint to save what another invocation needs to reconstruct the
work. This keeps the program's language, runtime, and internal state model out
of the infrastructure. It also means a resumed program should not depend on
variables or process handles from an earlier invocation.

Separate execution state from the lifetime of the sandbox. A cancelled Run
settles the execution decision; it does not establish that a process has
exited. When that distinction matters, [verify the process independently](verification.md#live-opensandbox-tests).

## A2A Tasks and Execution Runs serve different APIs

Use A2A to interact with an external agent and Execution to run a program in a
Workspace. Cancelling one does not cancel the other: the two APIs manage
different resources and are not aliases for each other.
