## ADDED Requirements

### Requirement: Offline startup validation

The offline check SHALL apply the daemon’s serialized catalog budget and active OTLP endpoint rules without running services.

#### Scenario: The endpoint or catalog is invalid

- **WHEN** the selected exporter cannot use its endpoint or the catalog exceeds the IPC limit
- **THEN** the check exits with a validation error and omits the endpoint value
