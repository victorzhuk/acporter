# Tasks

## 1. Registration providers

- [x] 1.1 Implement explicit setup and dry-run with destination resolution and effective-entry comparison. Compare previews with actual paths and confirm no file changes during preview.
- [x] 1.2 Implement Pi and Codex registration and document their native discovery paths. Use disposable user state to demonstrate that each host lists the tools and repeating setup causes no write.
- [x] 1.3 Implement omp profile discovery and dsh profile patch registration in their setup modules. Verify effective tool listing, including an omp registration imported from Codex. Run an existing ACP source profile before and after host setup and compare its launch settings.

## 2. Preservation and recursion

- [x] 2.1 Implement verified backup, guarded update, readback and conditional rollback. Inject backup failure, a name collision, verification failure and intervening edits. Compare previous bytes, modes and unrelated entries.
- [x] 2.2 Reject nested spawn from broker-owned workers. Load the real registered bridge in a child host and verify the parent alone can create the next session.
- [x] 2.3 Run the four-host acceptance matrix under a process deadline and worker cap. Record versions, effective destinations and tool-discovery evidence without credentials or live configuration changes.
