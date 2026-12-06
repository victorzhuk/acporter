# Tasks

Use existing-service-strict verification for the public session contract.
A green run requires exit zero and evidence that each named scenario executed.
The supervisor target runs zero cases without `--ignored`; such a run is no evidence.

## 1. Body shape per worker

- [x] 1.1 Extend `bin/acp_peer.rs` with the `fx` worker kind and the shape check. Cover the ACP object and the bare array in `tests/acp.rs`. Evidence (V1): `cargo test --locked -j 2 -p session --test acp` exited 101 with 52 passed and 1 failed. Only the standard worker case failed, with RPC code `-32602`; the fx case passed.
- [x] 1.2 Select the shape in `acp.rs` from the worker's own `initialize` result. Prove both shapes at the ACP boundary and through the supervisor. Evidence (V2): `cargo test --locked -j 2 -p session --lib --test acp` exited 0 with 61 lib tests and 53 ACP tests passing, and 1 unrelated lib test ignored. The marker test and both shape tests passed. Evidence (V3): the supervisor target under `crates/acporter/tests/support/manager.sh` with `--ignored` exited 0 with 62 passed, 0 failed, and 0 ignored, including both worker shapes.
- [x] 1.3 Describe both shapes in `docs/agents.md`. The diff review confirmed that the paragraph documents the ACP append object by default and the bare array for an fx marker object.
