## ADDED Requirements

### Requirement: Worker ownership during startup and teardown

The daemon SHALL acquire the endpoint before recovering telemetry. A closing worker SHALL retain its slot and state directory until the manager confirms it stopped.

#### Scenario: A second daemon starts

- **WHEN** two daemons share a runtime and telemetry store
- **THEN** only the endpoint owner records a start or recovers telemetry

#### Scenario: A worker stop fails

- **WHEN** the manager cannot confirm the worker stopped
- **THEN** the supervisor refuses new turns on the retiring handle, retains its slot, and retries on a later sweep
