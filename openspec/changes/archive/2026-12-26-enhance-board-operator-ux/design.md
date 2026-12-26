# Design

## Context

This design builds on the module and layout split in `restructure-board-modules`. The board supports terminals as small as 46x10. Existing keys remain fixed, including `k` for kill and `h` for History. This prevents Vim-style `j` and `k` navigation.

The existing footer combines results, filters, sort and hints in one line. Unix connection setup runs on the input thread. `Screen::enter` changes the terminal before it creates the value whose destructor restores it.

## Goals / Non-Goals

**Goals:** Make actions discoverable, reduce the steps to a worker that needs attention and keep the board usable with slow connections and limited terminals.

**Non-Goals:** Mouse support, custom keys, themes, fuzzy matching, transcripts or permission approval on the board.

## Decisions

### 1. Define key hints in one table

Each entry contains the key, description, view and availability test. Help and footer use the same table. The update function still matches keys directly. A test compares the table with handled keys so that help cannot omit an action.

Alternative: a configurable action dispatcher. No requirement needs configurable keys.

### 2. Give one input layer ownership

Use this order: kill confirmation, message editor, text filter, help, current view. Only the first active layer handles a key. Paste reaches editors only. This order keeps the existing rule that any key except `y` cancels a kill.

### 3. Share a small text editor

The message editor and text filter share a buffer and a byte cursor on a grapheme boundary. Use the Unicode support already present through `ratatui` when its public API is sufficient. Otherwise add `unicode-segmentation` as a direct dependency; it is already in the lock file through `ratatui`. The filter accepts one line and converts pasted line breaks to spaces.

Alternative: a text-area widget crate. It adds bindings and features that conflict with the board's small key set.

### 4. Use plain substring search

Build searchable text from fields already present in the worker row. Match lowercase text as one literal substring. Regular expressions and fuzzy ranking add errors and unstable order without a current need.

### 5. Show attention without moving the cursor

Keep the waiting state style and add a visible waiting count to the Workers title. The operator moves with `n`. Automatic movement could redirect attention or a pending action. Findings use severity text in addition to color.

### 6. Resolve styles once

`Theme::from_env` chooses named palette colors or no colors at startup. View functions request semantic styles such as waiting, error, focus and stale. Named colors follow the operator's terminal palette. The empty-value rule follows [no-color.org](https://no-color.org/).

### 7. Use `ratatui` scrollbars and the existing chart glyphs

Use the built-in `Scrollbar` when content exceeds its pane. Reserve one column only when it fits the existing width rules. At minimum size, use an `n/total` title instead.

Keep the chart glyphs because they already distinguish zero from missing data. Add peak and latest text. A new chart widget would change this contract for little gain.

### 8. Connect on one worker thread

Start at most one short-lived thread for each connection attempt. Send its result with an attempt number to the event loop. The current client already has connection and handshake deadlines. Quit does not join the thread. Replies with an old attempt number are dropped.

The loop checks results at the existing 250 ms in-flight wake interval. An async runtime is not needed.

### 9. Restore each terminal step

Install a panic hook before terminal changes. The hook restores the terminal and then calls the previous hook. Create the restoration guard immediately after raw mode succeeds. Track paste, cursor and screen steps so that cleanup also works after partial startup. Restoration can run twice.

`ratatui::init` handles the common terminal and panic setup but does not provide the board's input checks, bracketed paste or exact partial-failure reporting. Keep the local guard.

### 10. Measure the layout cache before enabling it

Default features are disabled, so the `ratatui` layout cache is inactive. Compare size, idle CPU time and draw time with `layout-cache` on and off. Enable it only if draw p95 improves and the size and warm-status limits still pass. The user-visible requirements do not depend on it.

## Risks / Trade-offs

- [More text crowds the minimum layout] -> Give prompts, state and wait age fixed precedence. Test each minimum size.
- [Paste support differs between terminals] -> Handle standard bracketed paste. Without it, input arrives as keys and an embedded Enter can submit; document this limit.
- [A connection thread outlives quit] -> It owns only its socket and exits at the existing deadline or with the process.
- [New shortcuts conflict with muscle memory] -> Do not change an existing key. Use only unassigned keys.
- [Color rules regress] -> Test styled buffers with color enabled and disabled.

## Migration Plan

No configuration or protocol changes. Update `docs/live-board.md` with the new keys. Roll back by installing the previous binary.
