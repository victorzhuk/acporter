# Design

## Context

The board already uses `ratatui` and a dirty flag to skip unchanged frames. `drive` polls input, sends due requests, drains replies and draws. `Model` handles keys, applies replies and renders. `Link` owns one daemon connection.

Six `Cell` fields change while a frame renders: the effective split, findings visibility and four inspector fields. Key handlers read them later. A key can therefore depend on the previous frame. Width thresholds for worker columns also exist in both the header and row builders.

## Goals / Non-Goals

**Goals:** Make update and layout testable without a terminal, make drawing read-only and give later board changes clear locations.

**Non-Goals:** Change the operator experience, add an async runtime, create a generic component framework or add a snapshot-testing dependency.

## Decisions

### 1. Follow the model, update and view pattern

Use one direction of data flow:

```text
terminal event | daemon reply | tick -> update(model) -> requests
model + terminal size -> layout -> view(frame)
```

The `ratatui` documentation describes this pattern for applications with central state. It fits because connection freshness, selection and control binding affect several panes. See [The Elm Architecture](https://ratatui.rs/concepts/application-patterns/the-elm-architecture/).

Alternative: a component trait with private state in each pane. It would spread selection and control safety over several owners.

### 2. Keep the synchronous loop

One terminal and one local socket do not need `tokio`. The `ratatui` FAQ also states that an async runtime is not required. Keep the current request timers, in-flight rules and dirty rendering.

### 3. Module layout

| Module | Responsibility |
|---|---|
| `board/mod.rs` | Arguments, startup and event loop |
| `board/terminal.rs` | Raw mode, alternate screen and restoration |
| `board/link.rs` | Client connection, request correlation and replies |
| `board/data.rs` | Snapshot, page and finding parsing |
| `board/model.rs` | Grouped state and derived worker list |
| `board/update.rs` | Keys, replies, timers and pending controls |
| `board/theme.rs` | Named styles |
| `board/view/` | Layout, Main, inspector, History and text formatting |

Keep `clean` and `hostile` available to their current callers. Do not add traits between these modules.

### 4. Compute geometry before it is needed

The model stores the last terminal size. A pure `main_layout(model, size)` returns pane areas, effective split, visible findings and inspector height. Update calls it to handle keys. View calls it with the frame area. Resize updates the stored size before either call.

Opening the inspector resolves in update. Scroll limits also resolve there. The six `Cell` fields disappear. First paint still occurs before user input is handled.

### 5. Use one worker column definition

Each column defines its title, width, minimum pane width and cell function in one ordered list. The table selects visible columns once and uses that list for headers, constraints and rows. Keep the current thresholds and order.

### 6. Test text buffers without a new dependency

Use the existing `ratatui` `TestBackend` helpers. Capture representative frames from the old implementation before moving code. Compare text and styles after each step. `insta` would help with frequent visual changes, but a small set of literal frames avoids another dev dependency.

## Risks / Trade-offs

- [The first frame or resize behaves differently] -> Compare first frame, resize and minimum-size buffers before and after the split.
- [A stored size differs from the frame] -> Refresh it from the terminal before layout and use the frame area for drawing.
- [Control binding changes during state grouping] -> Move the full revalidation path together. Keep reconnect and retarget tests unchanged.
- [Tests move together with a defect] -> Run unmodified pseudo-terminal tests, which use the built binary.

## Migration Plan

There is no data or protocol migration. Land the split in small behavior-preserving steps. Roll back by reverting the code or installing the previous binary.
