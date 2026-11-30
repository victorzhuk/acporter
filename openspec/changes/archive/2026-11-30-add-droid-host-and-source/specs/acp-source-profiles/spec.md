## MODIFIED Requirements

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
