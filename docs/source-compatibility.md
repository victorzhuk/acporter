# Source compatibility

Recorded 2026-11-25 on Linux against the installed sources. Rows are printed by
`cargo test --locked -p session --test live_sources -- --ignored --test-threads=1 --nocapture`.

These rows measure source behavior and credential readiness, not a parent host's MCP registration. A source must be ready for provider calls independently of host registration. See the [host registration runbook](host-registration.md) to register and verify a parent host.

| Source | Version | State | Init | Session | Prompt | Isolation | Without credentials | Credentials |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| agy | 1.5.14 | none | pass/pass | pass/pass | pass/pass | not-checked | pass/pass/pass | GEMINI_API_KEY:unset |
| omp | omp/19.2.0 | args:--session-dir | pass/pass | pass/pass | pass/pass | isolated | not-exercised | none |
| dsh | 0.2.2-rc.5 | env:DSH_HOME | pass/pass | pass/pass | pass/pass | isolated | pass/pass/error(-32603) | DEEPSEEK_API_KEY:set |

## Prerequisites and unsupported behavior

- agy 1.5.14: none
- omp omp/19.2.0: none
- dsh 0.2.2-rc.5: none
