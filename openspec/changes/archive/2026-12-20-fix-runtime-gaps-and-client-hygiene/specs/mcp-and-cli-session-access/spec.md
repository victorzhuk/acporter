# Spec Delta

## ADDED Requirements

### Requirement: Idle continuation sweeper parking

With no pending permission continuations, the bridge SHALL park its expiry sweeper on a condition variable until insertion or shutdown.

#### Scenario: Idle continuation sweeper sleeps until needed

- **WHEN** a `stdio-bridge` process holds no pending modern permission continuations
- **THEN** its expiry sweeper parks on a condition variable with zero periodic 1-second wakeups
- **AND** inserting a continuation wakes the sweeper to retire it at its expiry deadline
- **AND** inserting an earlier deadline wakes a timed wait, and resolving a continuation prevents a second decision at expiry
- **AND** shutdown sets the stop flag and notifies the condition variable so the sweeper thread exits cleanly
