# Design

## Context

The current source registry ships agy, omp, and dsh. Host registration previews an entry and verifies it without changing host settings. See `proposal.md` for the motivation.

Recorded 2026-11-29: droid 1.23.0 starts ACP with `droid exec --output-format acp` and confirms protocol version 1. Its advertised controls are `autonomy_level`, `model`, and `reasoning_effort`. Its default autonomy value is `auto-medium`. Its default model is `claude-opus-5-5`.

Recorded 2026-11-29: droid stores MCP servers under `mcpServers` in `~/.factory/mcp.json`. The `droid mcp list` command connects to every server and prints its transport and localized state. `FACTORY_HOME_OVERRIDE` relocates the entire droid home, including authentication. No MCP tool-call timeout setting was found in the binary.

Recorded 2026-11-29: the droid executable is an ELF at `~/.bun/install/global/node_modules/@factory/cli-linux-x64/bin/droid`. Its process name is `droid`. Binary strings identify `join(home,".factory","mcp.json")`, the `{mcpServers:...}` schema, and a Claude-compatible `.mcp.json` import.

## Goals / Non-Goals

**Goals:**

- Support droid as a parent and as a named ACP source.
- Preserve existing readback and nested-worker safety contracts.

**Non-Goals:**

- Isolate droid worker credentials or session storage.
- Change MCP tool timeouts or supply MCP servers to workers.

## Decisions

### Packaged source and attribution

Add `crates/session/profiles/droid.toml` with this exact profile:

```toml
[sources.droid]
command = "droid"
args = ["exec", "--output-format", "acp"]
```

Add it to the four-entry `PACKAGED` array in `crates/session/src/registry.rs`. Do not set `state_env` or `state_args`. Droid workers share the normal droid home and its authentication. Add `droid` to the eight-entry `KNOWN_HOSTS` array in `crates/session/src/peer.rs`.

### Host registration

Probe P1 determines the effective destination, native list layout, and exact accepted delimiter. Use that evidence for preview and verification. Do not assume a delimiter or print an unverified command. Reject `setup droid --profile` as a usage error.

Classify the effective registration, including imported and project overrides. A matching shadowed file and a same-named connected row do not prove the effective launch. Require the exact executable and argument vector, an enabled entry, exact native state, and successful bridge `tools/list`. If effective launch cannot be established, report unverified or conflict, not `registered`.

Set `LC_ALL=C` and `LANG=C` only on the droid readback child in `crates/acporter/src/setup/process.rs`. Bound readback and every probe subprocess with a deadline. Do not accept a state token merely because it starts with `connected`.

A fleet narrows what one registration advertises and accepts. It is not an authorization boundary: any same-user caller may omit the fleet.

## Probe record

Probe P1 is an implementation task. Use two disposable configurations without touching the host's authentication or real registrations. First use a plain disposable `HOME` with `FACTORY_HOME_OVERRIDE` unset. Then use a different disposable `HOME` and a distinct override directory. Record which file is effective in each configuration.

For each configuration, record the exact add command and argument vector, accepted delimiter behavior, stored command and arguments, and native list layout and exact state. Exercise imported and project overrides, including a matching shadowed entry behind a conflicting effective entry. Establish which entry actually launches. Record no credentials.

Use the exact delimiter and argument vector proven by P1 in preview, classification, readback, and verification. If no form proves the intended launch, report the limitation and do not claim registration. ACP initialization and an authenticated turn are separate probes. Limit each compatibility claim to the stages actually exercised.

Attribution is diagnostic, not an authorization bypass. Test a droid-shaped nested fixture against the same daemon as its parent. Require `nested_spawn`, including with a fleet, and `nested_control` for worker-addressed actions without state changes. A parent request against that endpoint succeeds. A missing socket is not proof. Preserve handle-addressed semantics and the packaged worker environment allowlist.

## Risks / Trade-offs

Droid sessions share `~/.factory` and may appear in the user's session list. An isolation wrapper would need to map credentials without relocating authentication unintentionally. The readback command connects to all configured MCP servers, so its deadline bounds verification.

## Migration Plan

Ship the profile and host registration together. Operators apply the previewed registration themselves, then run `setup droid --verify`. Existing profiles and registrations remain unchanged. Removing the packaged profile and registration support reverts this change without modifying user configuration.
