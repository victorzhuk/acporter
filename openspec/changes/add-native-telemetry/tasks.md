# Tasks

## 1. Collect and query

- [ ] 1.1 Connect typed worker observations, unit accounting and framed IPC/ACP transfer counts to the daemon collector. With a deterministic peer, assert byte and frame totals for split writes, warm turns, cold startup and partial frames.
- [ ] 1.2 Implement bounded IPC snapshots and paged history. Test mixed connections, workspace and daemon scope, foreign and expired cursors, permission waits, absent first answers, capacity errors, missing CPU samples and sequence gaps using a deterministic client.
- [ ] 1.3 Exercise recognizable payload markers through the CLI and bridge. Inspect snapshots, retained records, the observation stream and Collector output. The detector and board changes verify their respective consumers.

## 2. Retain and export

- [ ] 2.1 Implement private rotation, pruning, restart recovery and history queries. Verify histogram merging, both retention limits, workspace separation, a truncated tail and a full disposable state volume while a turn completes.
- [ ] 2.2 Implement noop and OTLP/HTTP. Assert zero exporter connections under noop. Verify metric values and labels against a real loopback Collector. Exercise rejection, partial acceptance, retry exhaustion and slow responses.
- [ ] 2.3 Record elapsed-time and worker limits for the acceptance run. Compare workload counters with observation queries and export active versus inactive. Record the warm-status p95 baseline for the board release check.
