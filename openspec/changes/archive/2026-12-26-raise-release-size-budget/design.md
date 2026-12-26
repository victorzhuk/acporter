# Design

## Context

Two scripts and two test files each contain the limit. The release profile already uses `opt-level = "z"`, fat LTO, one codegen unit and symbol stripping.

## Goals / Non-Goals

**Goals:** Give the planned features measured room and still fail on uncontrolled growth.

**Non-Goals:** Change the compiler profile, remove features or rewrite historical records.

## Decisions

### 1. Set the limit to 3,500,000 bytes

This adds 509,088 bytes above the current build. Each later change records its own size difference, so the added room stays visible.

Alternatives: keep 3,000,000 bytes and reclaim space before every feature, which can delay or cut board work. Remove the limit, which leaves growth to manual review.

### 2. Change every active check together

Update the comparisons, `limit=` record fields and messages in one commit. A partial update could report `met` in one place and fail in another. A shared constant across shell scripts and separate test binaries needs more plumbing than four literal edits justify.

### 3. Keep old measurements

Existing records show the limit that applied when they were captured. Add the current limit in the surrounding text and do not edit the record lines.

## Risks / Trade-offs

- [The new room encourages growth] -> Require a before and after byte count in each feature change.
- [One check keeps the old limit] -> Search active files for both literal forms after the edit.
