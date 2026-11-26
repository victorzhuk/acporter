# Turn routing

## Context

Draft §6 blocks on a single daemon reply and maps an unknown method to a successful JSON-RPC result. ACP notifications carry answer chunks. The prompt response supplies the terminal stop reason. Agent-to-client requests may arrive between them. [ACP prompt turns](https://agentclientprotocol.com/protocol/v1/prompt-turn)

## Goals / Non-Goals

Keep spawn and send attached through turn completion. Clients that support progress can display updates during the turn. Preserve a usable session after successful completion.

## Decisions

Keep the CLI, MCP bridge and local IPC framing in `crates/acporter`. The daemon maps `session` events to IPC frames. The CLI and MCP bridge consume those frames and return caller decisions over the socket. Only the daemon drives the live supervisor. Exercise this boundary through the installed command shape in `crates/acporter/tests/`, using the same deterministic ACP peer as the session tests.

Use bounded newline-delimited JSON on the private socket. Negotiate the IPC version before dispatch. Give each request a connection-local operation ID. Separate request, update, permission request, decision, cancel, terminal result and error frames. Carry an additional action ID for permission decisions. Use independent bounded readers and serialized writers so a waiting prompt never owns the input loop. Reject malformed and oversized frames before unbounded allocation. Backpressure or EOF cancels the affected work. Logs go to stderr.

Use the caller’s launch directory as workspace. Expose the four named operations via explicit dispatch and input schemas. Spawn takes source and prompt, send takes handle and prompt, close takes handle, and status accepts an optional handle. Assemble only agent answer content into the bounded final answer. Preserve stop reasons. Fail explicitly on output-budget exhaustion. Send progress only as supported by the calling client. Protocol errors use the JSON-RPC error envelope. Report worker failures as failed tool results or nonzero CLI exits. [JSON-RPC](https://www.jsonrpc.org/specification) · [MCP tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)

The 2025 revision uses initialize and initialized. Relay permission choices through negotiated elicitation. The 2026 revision accepts direct versioned requests and implements server/discover. For supported elicitation return input_required with opaque requestState. Keep the paused ACP turn in the daemon. Bind continuation state to the caller, original arguments, pending action and expiry. Atomically consume the decision before answering the child. Continuing the same operation must never spawn or send again. Check advertised support for human input. Use the controlling terminal for interactive CLI choices and keep protocol stdout clean. Decline or cancel pending requests when no eligible human answers. [MCP versioning](https://modelcontextprotocol.io/docs/2026-07-28/learn/versioning) · [Multi-round-trip requests](https://blog.modelcontextprotocol.io/posts/2026-07-28/)

## Risks / Trade-offs

The IPC handshake reports the running daemon's build version separately from the negotiated wire revision. Installation readiness checks compare that build version with the verified candidate before accepting its status response.

IPC delivery and host receipt are separate events. Track provisional first handles through bridge output, cancel on observed disconnect, and expire unclaimed sessions after a bounded interval if delivery is ambiguous. Set finite startup, turn, permission, cleanup and idle deadlines. Ordinary reconnects never automatically resubmit side-effecting prompts. Exercise cancellation during permission, output and handoff separately.
