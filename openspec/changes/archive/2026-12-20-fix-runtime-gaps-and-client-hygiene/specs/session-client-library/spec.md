# Spec Delta

## ADDED Requirements

### Requirement: Blocking idle client demux

The idle demux thread SHALL block on socket reads without periodic timeouts. It SHALL exit promptly on client drop, EOF, `ECONNRESET` or `EPIPE`.

#### Scenario: Idle demux thread blocks until frame or close

- **WHEN** a `Client` stays connected with no frames arriving
- **THEN** its demux thread blocks in the socket read without 1-second timeout wakeups
- **AND** dropping the `Client` or closing the peer socket wakes and exits the demux thread within `< 100 ms`
- **AND** handshake and operation deadlines remain effective when a peer sends only a partial frame
- **AND** disconnect wakes all pending operations without waiting for another frame
