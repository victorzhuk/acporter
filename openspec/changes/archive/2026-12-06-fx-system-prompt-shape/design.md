# Design

## Two worker shapes

ACP v1 stabilized `SystemPrompt` as an object with `mode` and `content`, and `mode` is required. fx reads `systemPrompt` as a bare content array and returns `invalid_params` for the object before any session exists ([fx parser](https://github.com/vercel-labs/fx/blob/6196071b3c1b8bca22614164a5597e4a11c1b2e7/src/acp/client_instructions.zig#L39-L69)). The array is not an ACP v1 shape.

No capability advertisement distinguishes the two shapes. The daemon therefore reads the worker's identity from the `initialize` result it already stores.

## fx marker

`agentCapabilities._meta.fx` is the capability extension namespace fx documents, and fx writes it as an object on every `initialize` ([fx initialize response](https://github.com/vercel-labs/fx/blob/6196071b3c1b8bca22614164a5597e4a11c1b2e7/src/acp/types.zig#L292-L296)). The daemon counts an object value as fx. A missing, null or non-object value leaves the ACP object in place.

## Delivery

`new_session_with_bundle` builds the one text block, then wraps it in the ACP object or in the bare array. The capability gate, the shared startup deadline, the refusal codes and the no-retry rule are unchanged. The body text is never altered.

## Peer fixture

`ACP_PEER_SYSTEM_PROMPT=fx` advertises the capability with the fx marker. The fixture rejects a `systemPrompt` shape that its worker kind does not read, so a wrong shape fails the spawn the way the real worker fails it.
