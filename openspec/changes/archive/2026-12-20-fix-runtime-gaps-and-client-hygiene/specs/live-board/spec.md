# Spec Delta

## ADDED Requirements

### Requirement: Valid feed cursor continuation and dirty rendering

Main feed requests with a cursor SHALL omit `from`, `to` and `limit`. The board SHALL skip unchanged frames and adjust idle waits up to one second.

#### Scenario: Multi-page findings feed continuation

- **WHEN** the Main 60-minute findings feed returns a continuation `cursor`
- **THEN** the board sends the next feed request with that `cursor` and preserves scope and filters and omits `from`, `to` and `limit` on the wire
- **AND** pagination continues cleanly up to the feed page cap without causing `invalid_request` or dropping the daemon connection

#### Scenario: Dirty-driven terminal rendering and idle poll pacing

- **WHEN** no terminal event, resize, daemon reply, or displayed whole-second `stale_for`/`sample_age_ms` change occurs during a wake slice
- **THEN** the board skips redrawing the terminal frame
- **AND** `event::poll` waits `min(WAKE, next_due - now)` while requests are in-flight and `min(1s, next_due - now)` while idle
- **AND** key presses, resizes, and replies trigger a redraw before the next blocking wait
- **AND** the first frame renders immediately and an expired, ineligible timer cannot cause a busy loop
