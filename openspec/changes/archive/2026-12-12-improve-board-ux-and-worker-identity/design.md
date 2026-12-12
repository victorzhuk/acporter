# Design

## Identity at session startup

Resolve identity once in the session layer. The supervisor owns local publication approval. A source may advertise arbitrary text in an otherwise valid ACP option. Passing a character check alone cannot authorize publication.

Use exact, structurally valid picks in the local catalog for the same source and control. Preserve the existing approved model display name for compatibility. Apply the structural and provenance rules in the native telemetry delta to every published candidate. A value pick authorizes that value. It does not authorize an arbitrary display name attached to it. Do not copy prompts, system prompts, free-form configuration or unknown controls.

Use the current startup exchange. Resolve explicit selections against the advertised options, including groups. Confirm all applied control IDs and values in the final reply under the existing startup deadline. Keep the matched option when a confirming reply contains only current values. For defaults, use the final active control and its unique matching option. A missing, ambiguous or rejected optional label yields null. A refused required selection still fails startup before the first prompt.

Carry approved model attribution through the existing session model, status, worker-start notification and ready observation. Raw role selection can resolve through either the role or model control. Publish a raw role only after selection succeeds and local approval covers the resolved control. A catalog agent takes precedence in the table. Read-only status comes from the supervisor's launch policy and verification. An ACP mode named read-only cannot assert enforcement.

## Worker measurements and findings

Maintain one in-memory record per live display ID in the collector. Start its monotonic uptime on Starting. Use the same terminal turn event and measured duration as the collector's completed-turn totals. Include unsuccessful outcomes represented by that event. A busy refusal does not finish a turn. Apply ACP transfers to their worker, preserving direction, framing bytes and aggregate counts. Collect terminal tool counts with bounded per-turn identity tracking. Minute rollover cannot reset the worker's deduplication state. Closing a worker releases its row and state.

Serialize additive version 1 members as defined in native telemetry. Keep last-turn duration distinct from the per-turn telemetry object. Missing fields on a legacy daemon mean unavailable. Measured zero and verified false remain distinguishable. Use sparse tool counts and preserve the existing IPC frame bounds. Project only approved identity and bounded numeric measures to the analyst. Preserve existing workspace and error masking and the detector, journal and OTLP contracts.

The scoped history feed supplies recent findings. Add an optional `workerRef` containing the daemon instance and worker display ID to new worker-attributed finding records. Include it in the local history page byte budget and omit it from analyst history. Built-in detections use collector context. External detections inherit the validated observation they cite. Legacy records and scope-wide findings remain readable in Findings. Only an exact instance and worker match in the authorized scope qualifies for a worker's inspector. Numeric evidence, workspace, source and controller alone cannot identify a worker. Minute aggregates require no schema change.

## Main board

Render worker and finding details through a shared inspector. Prefer a right pane on wide terminals or a bottom pane when height permits. Size columns against the actual Workers pane after borders and spacing. Reserve room for state, wait age, a selectable row and the footer. Use the compact detail presentation when neither split fits. Preserve visibility and orientation preferences across resize. Keep all detail reachable by keyboard, including overflowing evidence and tool counts.

Allocate at least 34 columns for a right inspector and retain at least 66 columns for Workers (80 under `--all`) when Auto chooses it. Prefer roughly 40% for the inspector within those limits. A bottom inspector needs at least seven rows after reserving the list and footer. Use the same detail renderer for the temporary inspector at the size floor. Enter opens it, Esc returns, and Page Up or Page Down scrolls overflow. Use yellow for permission waits and cancellations, green for busy, cyan for startup and the focused pane, gray for idle, and red for errors. Keep text state and outcome indicators readable with color disabled.

Build visible worker rows by applying workspace, source and state filters before controller grouping. Sort workers within each group. Preserve selected instance and display ID across refresh and sort. Show active filters and sort order. Keep scope-wide header measurements and the newest scoped findings independent of worker filters and History navigation. Distinguish loading or failed findings reads from a successful empty result.

Route input to the active editor or confirmation before Main shortcuts. Bind an action to connection generation, snapshot instance and worker display ID. Recheck capability, freshness and the visible target before dispatch, including pending and queued work. User movement, filtering, folding, removal or reconnection must never redirect a command to another row. Preserve single-flight controls, permission refusal and visible result notes.

## Compatibility and recovery

Older boards ignore additive worker fields. New boards render unavailable fields explicitly and preserve the existing capability gate. Older findings lack trusted worker attribution. They remain visible in their scoped list. Reader compatibility permits rollback to the previous binary without rewriting retained records. Live daemon installation and worker restarts are separate operational actions.
