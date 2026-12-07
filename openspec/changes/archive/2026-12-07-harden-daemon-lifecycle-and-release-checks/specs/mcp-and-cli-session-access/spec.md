## ADDED Requirements

### Requirement: Request and handle ownership

The daemon SHALL apply request ID uniqueness to every new operation and serialize disconnect reclamation with handle adoption.

#### Scenario: A pending ID is reused

- **WHEN** a catalog or snapshot request reuses an in-flight turn ID
- **THEN** the daemon sends an uncorrelated invalid request error and closes the connection

#### Scenario: Disconnect races a claim

- **WHEN** a claim and the originating connection’s disconnect concern the same unclaimed handle
- **THEN** the first claimant keeps the session or the claim receives unknown_handle once cleanup owns it

#### Scenario: An unclaimed workspace moves

- **WHEN** the workspace is renamed after a spawn result is delivered and the client disconnects before claiming it
- **THEN** the daemon stops the worker and releases its state after the stop succeeds
