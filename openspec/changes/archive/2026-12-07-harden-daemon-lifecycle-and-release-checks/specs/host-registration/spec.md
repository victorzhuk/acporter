## ADDED Requirements

### Requirement: Bounded subprocess reads

Setup SHALL enforce its 4 MiB bridge line limit during reads. Manager control commands SHALL enforce deadlines and a 4 MiB capture limit per stream.

#### Scenario: Output exceeds its budget

- **WHEN** a helper exceeds the byte limit before ending a line or stream
- **THEN** the command fails within its deadline and captures only bounded output
