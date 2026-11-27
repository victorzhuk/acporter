# Detector execution

## Context

The native telemetry change owns the sanitized stream and history store. A detector may only interpret observations. Existing supervisor deadlines still own worker cleanup.

## Goals / Non-Goals

Make common failure evidence available without configuration and let operators install detectors without rebuilding the daemon. Detection supplies evidence for operator decisions.

## Decisions

Run two built-ins against the same observation model. The runtime detector correlates a terminal reason with the supervisor's recorded stop intent and cgroup evidence for that worker. A signal alone cannot establish OOM. Deadline findings carry the phase and elapsed time.

For each active turn, evaluate distinct terminal tool outcomes in observation order. Keep the current failed kind and at most five recent timestamps. Age out timestamps older than 60 seconds. Emit at the threshold once per continuous run, rearming when the streak breaks or the window falls below threshold. Keep bounded deduplication state for observed call keys. Unknown identity, missing kind, or tracking overflow breaks continuity. Waits and streaming updates do not count as failures. [ACP tool calls](https://agentclientprotocol.com/protocol/v1/tool-calls)

Read executable paths and argv from operator TOML. Launch directly with pipes and bounded diagnostics. Each explicitly trusted executable runs under the daemon user's authority and sees sanitized observations across its configured daemon. The protocol supplies no mutation operations. Use one bounded queue per engine, sequence numbers, and an explicit gap on loss. Negotiate version 1 before sending observations. Reject an unsupported version and expose the reason. Registrations live in [[telemetry.detector]] tables of config.toml with name and argv; the built-in detectors are named runtime and retry.

For version 1, exchange newline-delimited JSON objects with a type discriminator. Send a hello, require a ready reply with the matching version, then send observations and gaps. Observations carry a sequence, observation kind, scoped display key, numeric measurements and enumerated outcomes. Accept a finding with the observed sequence, rule, severity and bounded numeric evidence. Resolve scope and source from the daemon's recent sequence map. Reject expired references and invalid fields. Assign engine identity in the daemon. Only validated findings enter retention. Deduplicate repeated findings for the same engine, rule and triggering sequence.

## Risks / Trade-offs

Track delivered observation references per engine process and handshake. On restart, invalidate that process's references. A guessed global sequence or an observation dropped for this engine cannot authorize a finding.

A subprocess can stall in either direction. Bound framing, resource use, outstanding input and shutdown. Track handshake and liveness separately from finding frequency. Use a versioned ping/pong heartbeat to detect a silent hung process. Stop and reap failed engines and their descendants, then apply capped restart backoff. Reset detector coverage on restart. Treat unsupported or sparse worker reporting as unknown.
