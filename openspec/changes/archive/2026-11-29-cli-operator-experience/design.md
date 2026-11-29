# Design

## Context

A single `acporter` binary runs the public CLI, internal launchers, and stdio bridge. The command parsers also serve noninteractive callers. The session daemon already sends all fields needed for a readable CLI result.

## Goals / Non-Goals

- Make help available offline, including for commands that normally need a daemon or terminal.
- Make session output readable without requiring scripts to change.
- Keep protocol values, workspace scope, permission routing, and host verification unchanged.
- Do not add a parser or styling dependency. Do not install, restart, register, or call a live provider for acceptance.

## Decisions

- Match help only at command boundaries. Share each synopsis with its usage diagnostic. Keep gate forwarding on `OsString`.
- Choose text or JSON once from stdout and the global prefix. Format text directly from the response value. Complete output before claiming a spawned session.
- Keep permission on `/dev/tty` and progress on terminal stderr. Sanitize display text without modifying protocol fields or choice IDs.
- Print registration instructions through the existing setup path. Keep the first fenced snippet copyable. Use the host registration guide as the canonical runbook.

## Risks / Trade-offs

Scripts that allocate a terminal must use `acporter --json COMMAND`. A pipe retains the current JSON format. PTY acceptance tests must use a disposable manager and the peer fixture. Piped output cannot substitute for an unavailable PTY check.

## Migration Plan

Update CLI help and docs together. Publish the explicit JSON prefix for terminal automation. No data migration or registration rewrite is needed.

Existing checked tasks record historical evidence. Independent revision-matched evidence for ignored CLI and MCP cases remains a pre-archive gate.
