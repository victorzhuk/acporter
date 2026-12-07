## Implementation and verification

- [x] Bind the endpoint before telemetry recovery and check that only its owner records a start.
- [x] Retain capacity on failed stops and exercise retry under a disposable manager.
- [x] Resolve claim and disconnect under one lock and check duplicate request IDs on the wire.
- [x] Share offline and startup validation and redact endpoint diagnostics.
- [x] Bound setup lines and manager output during reads.
- [x] Select the verified executable across release scenarios and require scenario evidence.
- [x] Verify workspace and candidate scenarios.

## Verification

`make test` and `make build` passed. The Droid fixtures passed under both `/tmp` and `/var/tmp`.

The local musl candidate had SHA-256 `10b7f2f442ce6516c51ed6aba1ded3bd9db2daa305c12c09e7032a400f5c6ae5`. It passed 11 daemon scenarios, the six-host registration matrix in bare and fleet modes, the nested-session suite, nine installer scenarios and the release report in disposable user managers. Two supervisor scenarios verified capacity and stop retries.

Published-asset attestation and authenticated provider acceptance require a tagged release and a support-host run.
