# Spec Delta

## ADDED Requirements

### Requirement: Board key help

The board SHALL open a scrollable help view with `?` from Main and History. It SHALL list all keys by context and identify controls that are unavailable. Esc or `?` SHALL close it and restore the previous view and selection. No worker action can start from help.

#### Scenario: Help at minimum size

- **WHEN** the operator presses `?` in a 46x10 terminal
- **THEN** all help entries are reachable with Up, Down, Page Up and Page Down

#### Scenario: Action keys in help

- **WHEN** help is open and the operator presses `k`, `i` or `m`
- **THEN** the board sends no request and opens no confirmation or editor

#### Scenario: Question mark in text input

- **WHEN** a text editor is open and the operator presses `?`
- **THEN** the character enters the text

#### Scenario: Help during kill confirmation

- **WHEN** a kill confirmation is open and the operator presses `?`
- **THEN** the board cancels the confirmation without opening help

### Requirement: Contextual footer

The footer SHALL show key hints that apply to the current view, focus and selection. Confirmation prompts, control results and active filters SHALL take precedence over hints. The board SHALL omit whole hints that do not fit. It SHALL show `? help` whenever help is available and no confirmation or editor owns the footer.

#### Scenario: Worker selected

- **WHEN** an eligible worker is selected and width permits
- **THEN** the footer shows the interrupt, message and kill keys

#### Scenario: Findings focused

- **WHEN** Findings has focus
- **THEN** the footer omits worker action keys

#### Scenario: Narrow footer

- **WHEN** hints exceed the footer width
- **THEN** no hint is cut in the middle and `? help` remains visible

### Requirement: Worker text filter

Main SHALL open a text filter with `/`. It SHALL match a case-insensitive substring in worker ID, source, state, role, agent, model, controller and workspace label. The text filter SHALL combine with all other Main filters. It SHALL NOT affect header totals, Findings or History.

#### Scenario: Live filtering

- **WHEN** the operator types in the text filter
- **THEN** the table updates for each edit and shows matching and total worker counts

#### Scenario: Keep or cancel

- **WHEN** the operator presses Enter or Esc in the text filter
- **THEN** Enter keeps the new text and Esc restores the text that applied before editing

#### Scenario: Cancel a filter with no matches

- **WHEN** an edit hides every worker and the operator presses Esc
- **THEN** the previous filter, match count and previously selected worker return if that worker still matches
- **AND** the board sends no worker control

#### Scenario: Shortcut characters

- **WHEN** the operator types `k`, `q` or `/` in the text filter
- **THEN** the characters enter the filter and start no action

#### Scenario: Clear filters

- **WHEN** the operator presses `c` on Main
- **THEN** the board clears text, workspace, source and state filters and preserves sort order and a valid selection

### Requirement: Direct list navigation

Main SHALL use Home and End to select the first and last row in the focused list. `n` SHALL select the next visible worker that waits for permission and wrap at the end. On a finding with an exact live worker reference, `g` SHALL select that worker.

#### Scenario: Next waiting worker

- **WHEN** several visible workers wait and the operator presses `n` repeatedly
- **THEN** selection visits each waiting worker in table order and then wraps

#### Scenario: No waiting worker

- **WHEN** no visible worker waits and the operator presses `n`
- **THEN** selection does not change and the footer reports that no visible worker waits

#### Scenario: Finding worker hidden

- **WHEN** the operator presses `g` for a live worker hidden by a filter or fold
- **THEN** selection does not change and the footer states why the worker is hidden

#### Scenario: Finding from an old daemon instance

- **WHEN** a finding references another daemon instance or a closed worker
- **THEN** `g` selects no worker, even if its display ID is in use

### Requirement: Visible scroll position

The board SHALL show scroll position when a worker list, finding list, inspector or help view exceeds its area. The indicator SHALL NOT hide `STATE`, `WAIT` or a control prompt.

#### Scenario: Overflowing worker list

- **WHEN** the worker list exceeds the visible rows
- **THEN** the pane shows the selected position relative to the full list

#### Scenario: Content fits

- **WHEN** all content fits its pane
- **THEN** the pane shows no scroll indicator

### Requirement: Safe message editing

The message editor SHALL support Left, Right, Home, End, Backspace and Delete at extended grapheme boundaries. It SHALL accept multiline bracketed paste without submitting. Enter SHALL submit the complete text once. The editor SHALL keep the cursor visible, name its target and show line and byte counts.

#### Scenario: Paste during kill confirmation

- **WHEN** a bracketed paste contains `y` while a kill confirmation is active
- **THEN** the board sends no kill request

#### Scenario: Multiline paste

- **WHEN** the operator pastes text that contains line breaks
- **THEN** the editor retains the line breaks and sends nothing until a separate Enter key

#### Scenario: Paste outside an editor

- **WHEN** pasted text contains Main shortcut characters and no editor is open
- **THEN** the board ignores the paste and starts no action

#### Scenario: Control characters in paste

- **WHEN** pasted text contains control characters other than line breaks and tabs
- **THEN** the editor removes them before display or submission

#### Scenario: Wide characters

- **WHEN** the operator edits text with combining or double-width characters
- **THEN** cursor movement and deletion keep valid characters and the visible cursor matches the edit position

### Requirement: Color-independent display

The board SHALL emit no foreground or background color when `NO_COLOR` is present and not empty. Bold and reverse styles MAY remain. State, severity, selection, focus and staleness SHALL remain distinguishable without color. Color output SHALL use terminal palette colors.

#### Scenario: Color disabled

- **WHEN** the board starts with `NO_COLOR=1`
- **THEN** its output contains no color sequence and the selected row and focused pane remain identifiable

#### Scenario: Empty variable

- **WHEN** `NO_COLOR` is set to an empty value
- **THEN** the board uses its normal colors

### Requirement: History value context

Each History series SHALL show its peak and values for the latest displayed minute with units beside its chart when width permits. Missing coverage SHALL remain distinct from zero.

#### Scenario: Missing latest minute

- **WHEN** the latest minute has no coverage
- **THEN** its value shows as unavailable instead of zero

#### Scenario: No covered minutes

- **WHEN** no displayed minute has coverage for a series
- **THEN** both peak and latest show as unavailable

#### Scenario: Narrow History

- **WHEN** peak and latest values do not fit beside a legible chart
- **THEN** the chart remains visible and the board omits these values

### Requirement: Responsive connection attempts

The board SHALL process keys and resize events while it connects or waits for the daemon handshake. A pending attempt SHALL NOT delay quit. A result from an abandoned attempt SHALL NOT change board state.

#### Scenario: Stalled handshake

- **WHEN** the daemon accepts a connection and sends no hello reply
- **THEN** the board handles resize and quit within 250 milliseconds
- **AND** the attempt ends at its existing connection deadline

### Requirement: Terminal recovery after failure

The board SHALL restore terminal input mode, screen, cursor and paste mode after a panic or a failure during any startup step. The failure message SHALL appear on the normal screen.

#### Scenario: Panic while active

- **WHEN** the board panics after it enters the alternate screen
- **THEN** the terminal is usable and the panic message is visible after exit

#### Scenario: Partial startup failure

- **WHEN** raw mode starts and a later startup step fails
- **THEN** the board restores the original input mode and exits with status 1
