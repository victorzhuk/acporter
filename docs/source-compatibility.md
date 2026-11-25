# Source compatibility

Recorded 2026-11-25 on Linux against the installed sources. Rows are printed by
`cargo test --locked -p session --test live_sources -- --ignored --test-threads=1 --nocapture`.

| Source | Version | State | Init | Session | Prompt | Isolation | Without credentials | Credentials |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| agy | 1.5.14 | none | pass/pass | pass/pass | pass/pass | not-checked | pass/pass/pass | GEMINI_API_KEY:unset |
| omp | omp/19.2.0 | args:--session-dir | pass/pass | pass/pass | pass/pass | isolated | not-exercised | none |
| dsh | 0.2.2-rc.5 | env:DSH_HOME | pass/pass | pass/pass | error(-32603)/error(-32603) | not-checked | pass/pass/error(-32603) | DEEPSEEK_API_KEY:unset |

## Prerequisites and unsupported behavior

- agy 1.5.14: none
- omp omp/19.2.0: none
- dsh 0.2.2-rc.5: missing credential: DEEPSEEK_API_KEY, isolation unproven
