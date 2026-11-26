# Tasks

## 1. Caller interfaces

- [x] 1.1 Implement the four CLI operations and correlated IPC frames. Check that an idle daemon reports its build version during IPC negotiation. Run a deterministic worker through the real CLI and daemon and compare the assembled answer, handle and stop reason.
- [x] 1.2 Implement explicitly named MCP tools and revision-specific discovery, negotiation and error responses. Exercise both 2025 initialization and a direct 2026 call over real stdio, including malformed requests and unknown methods.
- [x] 1.3 Implement bounded concurrent I/O. Interleave two sessions, block a reader and inject an oversized frame or daemon EOF. Verify correlation, finite failure and continued service.

## 2. Human decisions and cancellation

- [x] 2.1 Map ACP permission options to interactive terminal choices and negotiated 2025 elicitation. Record that an explicit choice reaches only the originating action and unattended calls grant nothing.
- [x] 2.2 Implement 2026 input_required continuation lookup and atomic consumption. Race two valid replies, replay a consumed reply, and submit expired and wrong-caller replies. Verify a wrong caller cannot consume a pending action. Count worker prompts and decisions to prove single delivery.
- [x] 2.3 Handle cancellation, lost callers and provisional handles. Disconnect during startup, permission and first-result delivery. Verify worker cleanup and cancellation of outstanding approvals under bounded test execution.
