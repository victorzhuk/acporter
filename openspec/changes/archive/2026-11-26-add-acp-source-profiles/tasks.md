# Tasks

## 1. Source registry

- [x] 1.1 Create the root Cargo workspace and its first member, the private library `session` in `crates/session`. Pin the toolchain, commit the root lockfile, and verify `cargo build --locked -p session` on Linux.
- [x] 1.2 Implement the TOML schema, registry trust checks and full-record overrides. Exercise invalid ownership, duplicate names, unsupported fields and missing executables with disposable config.
- [x] 1.3 Implement executable resolution, literal argv and environment filtering. Capture child argv and environment names with a deterministic ACP stdio peer and verify excluded inputs stay absent.

## 2. Source compatibility

- [x] 2.1 Ship TOML profiles for agy, omp, and dsh. For each recorded version, run two concurrent sessions with disposable state and the documented authentication inputs. Verify both can authenticate and that a state write in one isolated session is absent from the other. Record missing prerequisites and unsupported behavior per source.
- [x] 2.2 Register a fourth local peer through TOML alone. Use the production profile loader and a direct ACP stdio probe to initialize two sessions in disposable homes. Verify literal argv, separate writable state, missing-auth diagnostics and cleanup under a wall-clock deadline and worker cap.
