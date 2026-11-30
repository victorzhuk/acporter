# acp-source-profiles Specification

## Purpose

Operators can register compatible local ACP executables and select them by name for a session.

## Requirements

### Requirement: Named executable profiles

The daemon SHALL resolve built-in and user-defined sources through the same TOML profile model.

#### Scenario: Fourth source

- **WHEN** the registry is loaded with a fourth compatible ACP v1 stdio executable and that source is selected by name
- **THEN** the resolved launch settings start the specified executable with the literal argument vector without a rebuild

#### Scenario: Shipped profiles

- **WHEN** a caller selects agy, omp, dsh, or droid with its documented prerequisites available
- **THEN** the selected command starts in ACP mode and accepts session initialization

#### Scenario: Droid source

- **WHEN** a caller selects droid by name
- **THEN** the daemon starts `droid exec --output-format acp` with the literal argument vector and the source confirms protocol version 1

### Requirement: Trusted launch settings

The daemon MUST accept launch settings only from the trusted user registry and packaged defaults. It SHALL preserve argument boundaries and restrict inherited environment variables.

#### Scenario: Unregistered source

- **WHEN** a caller submits a command line, unknown source name, or per-call executable override
- **THEN** the request fails before any process starts

#### Scenario: Argument fidelity

- **WHEN** a profile argument contains spaces or shell metacharacters
- **THEN** the child receives the literal argument as one value

#### Scenario: State and credentials

- **WHEN** two sessions run concurrently with a profile that requests isolated state and its required authentication inputs are available
- **THEN** both can authenticate using only approved inputs, and writes to one session's private state are absent from the other's

#### Scenario: Invalid registry

- **WHEN** the registry is malformed or writable by another user
- **THEN** startup fails with a diagnostic that omits secret values
