# Source profiles

## Context

Architecture draft §3.2 names three executables and assumes environment settings isolate their state. Local help confirms `agy acp` and `omp acp`. The installed dsh package documents `dsh --profile acp`. Command discovery establishes neither authentication nor isolation.

## Goals / Non-Goals

One registration describes a local ACP v1 stdio source. An operator can supply a wrapper for sources with extra startup requirements.

## Decisions

The root Cargo manifest owns workspace metadata and release settings. Source registration introduces the first member, `crates/session`, with package name `session` and `publish = false`. The supervision change adds `crates/acporter`, the executable that depends on `session`. Both use the root lockfile and toolchain pin.

Ship one TOML profile per built-in source. The registry and launch code treat those records like operator-defined profiles. Cover the profile boundary in `crates/session/tests/` using the same loader that the daemon will call. If a compatibility probe reveals a startup step that a profile cannot express, record that step and the affected version before introducing source-specific code. Operators can already register a wrapper executable.

Read operator profiles from `$XDG_CONFIG_HOME/acporter/config.toml` with the standard user config fallback. Embed the three defaults using the same schema. A user table of the same name replaces the complete default record. Reject duplicate keys, unknown settings, unsafe ownership or write permissions, and invalid records before listening. Ignore workspace files for executable selection. [XDG directories](https://specifications.freedesktop.org/basedir/latest/)

```toml
[sources.dsh]
command = "dsh"
args = ["--profile", "acp"]
state_env = "DSH_HOME"
env = ["DEEPSEEK_API_KEY"]
```

A record accepts five settings. `command` is a bare executable name resolved on the trusted search path, or an absolute executable path. `args` is the literal argument vector. `state_env` names the variable that receives the session-owned directory. `state_args` names flag elements that the launcher follows with the session-owned directory as the final arguments. A record sets at most one of `state_env` and `state_args`. `env` names optional variables copied from the daemon environment when they are set. `HOME`, `LANG`, `PATH` and `TMPDIR` are always copied when set and cannot be named by `env` or `state_env`. Packaged profiles live in `crates/session/profiles/<name>.toml`. Live results are recorded in `docs/source-compatibility.md`.

Use one TOML parser. A source is a keyed record with ordered argv and optional environment names. KDL supports nested, ordered nodes, but the launch contract has no ordered setup steps. Keep host registration formats independent of this registry. [TOML](https://toml.io/en/) · [KDL v2](https://kdl.dev/spec/)

Resolve commands against the operator’s trusted service search path before entering the workspace. Reject relative executable paths containing directory components and relative search-path entries. Pass argv directly. Build a minimal environment, copy only explicitly approved optional names, and inject the session-owned directory through a verified state variable or dedicated argv element. Keep credential values out of the registry and diagnostics. Read and validate at daemon startup.

## Risks / Trade-offs

A fresh state home can hide authentication or initialize plugins on first use. Verify two concurrent sessions per named source with disposable state and operator-provisioned credentials. For agy verify its documented directory flags against the recorded binary before choosing a default. The recorded agy 1.5.14 binary lists --app-data-dir and --gemini-dir and has no AGY_HOME variable. For dsh verify profile initialization under DSH_HOME. For omp verify actual writable state separation and supported profile settings. Clean only directories created by the broker. Missing auth must produce an actionable failure. [Antigravity ACP](https://antigravity.google/docs/ide/extensions/acp/) · [ACP initialization](https://agentclientprotocol.com/protocol/v1/initialization)
