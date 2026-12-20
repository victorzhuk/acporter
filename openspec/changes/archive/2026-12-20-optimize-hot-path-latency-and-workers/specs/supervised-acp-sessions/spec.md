# Spec Delta

## ADDED Requirements

### Requirement: Low-overhead worker launch and cleanup

After release verification, `acporter gate` SHALL replace itself via `exec` and preserve native signal attribution. A bounded pool SHALL handle idle and unclaimed teardown outside the sweeper. Manager and pipe waits SHALL use `poll(2)` and remain responsive to cancellation.

#### Scenario: Gate exec handoff

- **WHEN** `acporter gate` receives a valid release and launches the worker executable
- **THEN** the worker keeps the gate PID and inherits stdin with all bytes after the release intact
- **AND** SIGKILL produces `exitCode: 2` and `exitStatus: 9`
- **AND** an `exec` failure exits `1` with the existing `gate: cannot start` diagnostic

#### Scenario: Non-blocking reaper teardown

- **WHEN** one or more idle or unclaimed workers enter teardown, including a worker ignoring graceful shutdown
- **THEN** the daemon sweeper dispatches teardown to a bounded reaper pool and continues sampling live workers on its 1-second cadence without stalling
- **AND** `Phase::Closing` remains registered until `Fact::Closed` emits, and `Supervisor::stop(deadline)` joins active reaps before `collector.stop()` runs

#### Scenario: Event-driven manager and cancel-responsive pipe waits

- **WHEN** the manager invokes `systemctl` or writes to a worker pipe under cancellation
- **THEN** `systemctl` stdout, stderr, and exit wait on a single thread using `poll(2)` without spawning two reader threads or sleeping on fixed intervals
- **AND** `poll(POLLOUT)` waits at most 50 ms per slice so polled `cancelled()` checks interrupt blocked writes promptly
- **AND** output cap or deadline failure stops and reaps the child without waiting indefinitely for pipe EOF

#### Scenario: Reaper saturation and shutdown deadline

- **WHEN** the reaper queue fills while an unclaimed session expires
- **THEN** expiry prevents adoption, the sweeper keeps sampling and pending cleanup remains eligible for retry
- **AND** racing close, shutdown and retry produce one final close event per worker
- **AND** shutdown timeout reports failure within the shared deadline and prevents subsequent writes to stopped telemetry
