## ADDED Requirements

### Requirement: Executable identity in acceptance

Release acceptance SHALL execute the verified candidate in each scenario that invokes acporter and identify it by SHA-256. Publication SHALL require the default workspace tests to pass.

#### Scenario: The harness checkout advances beyond the tag

- **WHEN** host registration, isolation, or nested scenarios run against a published tag
- **THEN** daemon, client, and bridge invocations use the verified asset and the report requires scenario evidence
