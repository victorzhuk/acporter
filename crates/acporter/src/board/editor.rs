use ratatui::{crossterm::event::KeyCode, text::Span};
use unicode_segmentation::UnicodeSegmentation;

use super::data::{PEER_REPLY_MAX_BYTES, hostile};

/// Visible slice of an editor buffer scrolled so the cursor remains inside
/// the available column budget without splitting wide graphemes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct EditorWindow {
    pub(super) before: String,
    pub(super) at_cursor: Option<String>,
    pub(super) after: String,
    pub(super) cursor_col: usize,
}

/// Shared text buffer with a byte cursor pinned to extended grapheme
/// boundaries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TextEditor {
    text: String,
    cursor: usize,
    multiline: bool,
}

impl TextEditor {
    pub(super) fn single_line(initial: &str) -> Self {
        let mut editor = Self {
            text: String::new(),
            cursor: 0,
            multiline: false,
        };
        editor.insert_paste(initial);
        editor
    }

    pub(super) fn multiline() -> Self {
        Self {
            text: String::new(),
            cursor: 0,
            multiline: true,
        }
    }

    pub(super) fn text(&self) -> &str {
        &self.text
    }

    pub(super) fn into_text(self) -> String {
        self.text
    }

    pub(super) fn byte_len(&self) -> usize {
        self.text.len()
    }

    pub(super) fn line_count(&self) -> usize {
        1 + self.text.bytes().filter(|&byte| byte == b'\n').count()
    }

    #[cfg(test)]
    pub(super) fn cursor(&self) -> usize {
        self.cursor
    }

    pub(super) fn move_left(&mut self) {
        if let Some((start, _)) = self.prev_grapheme() {
            self.cursor = start;
        }
    }

    pub(super) fn move_right(&mut self) {
        if let Some(end) = self.next_grapheme_end() {
            self.cursor = end;
        }
    }

    pub(super) fn move_home(&mut self) {
        self.cursor = 0;
    }

    pub(super) fn move_end(&mut self) {
        self.cursor = self.text.len();
    }

    pub(super) fn backspace(&mut self) {
        if let Some((start, _)) = self.prev_grapheme() {
            self.text.drain(start..self.cursor);
            self.cursor = start;
            self.snap_cursor();
        }
    }

    pub(super) fn delete(&mut self) {
        if let Some(end) = self.next_grapheme_end() {
            self.text.drain(self.cursor..end);
            self.snap_cursor();
        }
    }

    pub(super) fn edit(&mut self, code: KeyCode) -> bool {
        let before = self.text.len();
        match code {
            KeyCode::Left => self.move_left(),
            KeyCode::Right => self.move_right(),
            KeyCode::Home => self.move_home(),
            KeyCode::End => self.move_end(),
            KeyCode::Backspace => self.backspace(),
            KeyCode::Delete => self.delete(),
            KeyCode::Char(c) => self.insert_char(c),
            _ => {}
        }
        before != self.text.len()
    }

    fn has_room(&self, bytes: usize) -> bool {
        self.text.len().saturating_add(bytes) <= PEER_REPLY_MAX_BYTES
    }

    pub(super) fn insert_char(&mut self, c: char) {
        if c == '\r' || c == '\n' {
            return;
        }
        let ch = if c == '\t' {
            if self.multiline { '\t' } else { ' ' }
        } else if hostile(c) {
            return;
        } else {
            c
        };
        if !self.has_room(ch.len_utf8()) {
            return;
        }
        self.text.insert(self.cursor, ch);
        self.cursor += ch.len_utf8();
        self.snap_cursor();
    }

    pub(super) fn insert_paste(&mut self, raw: &str) {
        let budget = PEER_REPLY_MAX_BYTES.saturating_sub(self.text.len());
        if budget == 0 || raw.is_empty() {
            return;
        }
        let mut filtered = String::with_capacity(raw.len().min(budget));
        let mut chars = raw.chars().peekable();
        while let Some(c) = chars.next() {
            let ch = match c {
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    if self.multiline { '\n' } else { ' ' }
                }
                '\n' => {
                    if self.multiline {
                        '\n'
                    } else {
                        ' '
                    }
                }
                '\t' => {
                    if self.multiline {
                        '\t'
                    } else {
                        ' '
                    }
                }
                c if hostile(c) => continue,
                c => c,
            };
            if ch.len_utf8() > budget - filtered.len() {
                break;
            }
            filtered.push(ch);
            if filtered.len() == budget {
                break;
            }
        }
        if filtered.is_empty() {
            return;
        }
        self.text.insert_str(self.cursor, &filtered);
        self.cursor += filtered.len();
        self.snap_cursor();
    }

    pub(super) fn window(&self, max_width: usize) -> EditorWindow {
        if max_width == 0 {
            return EditorWindow {
                before: String::new(),
                at_cursor: None,
                after: String::new(),
                cursor_col: 0,
            };
        }
        let items: Vec<(usize, &str, usize)> = self
            .text
            .grapheme_indices(true)
            .map(|(idx, g)| {
                let display = match g {
                    "\n" => "↵",
                    "\t" => " ",
                    other => other,
                };
                let width = match display {
                    "↵" | " " => 1,
                    other => Span::raw(other).width(),
                };
                (idx, display, width)
            })
            .collect();
        let cursor_idx = items
            .iter()
            .position(|(idx, _, _)| *idx >= self.cursor)
            .unwrap_or(items.len());
        let cursor_width = items
            .get(cursor_idx)
            .map_or(1, |(_, _, width)| (*width).max(1));
        let mut start = 0usize;
        let mut before_width: usize = items[..cursor_idx].iter().map(|(_, _, w)| *w).sum();
        while start < cursor_idx && before_width + cursor_width > max_width {
            before_width -= items[start].2;
            start += 1;
        }
        let mut before = String::new();
        for (_, display, _) in &items[start..cursor_idx] {
            before.push_str(display);
        }
        let mut used = before_width;
        let (at_cursor, after_start) = match items.get(cursor_idx) {
            Some((_, display, width)) => {
                if used + (*width).max(1) <= max_width {
                    used += *width;
                    (Some((*display).to_owned()), cursor_idx + 1)
                } else {
                    (None, items.len())
                }
            }
            None => (None, items.len()),
        };
        let mut after = String::new();
        for (_, display, width) in &items[after_start..] {
            if used + *width > max_width {
                break;
            }
            used += *width;
            after.push_str(display);
        }
        EditorWindow {
            before,
            at_cursor,
            after,
            cursor_col: before_width,
        }
    }

    fn prev_grapheme(&self) -> Option<(usize, &str)> {
        self.text[..self.cursor].grapheme_indices(true).next_back()
    }

    fn next_grapheme_end(&self) -> Option<usize> {
        let rest = &self.text[self.cursor..];
        let g = rest.graphemes(true).next()?;
        Some(self.cursor + g.len())
    }

    fn snap_cursor(&mut self) {
        self.cursor = self.cursor.min(self.text.len());
        if self.text.is_empty() {
            self.cursor = 0;
            return;
        }
        let mut best = 0;
        for (idx, _) in self.text.grapheme_indices(true) {
            if idx == self.cursor {
                return;
            }
            if idx < self.cursor {
                best = idx;
            } else {
                break;
            }
        }
        if self.cursor < self.text.len() {
            self.cursor = best;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_navigation_insert_backspace_and_delete() {
        let mut ed = TextEditor::single_line("abcd");
        assert_eq!(ed.cursor(), 4);
        ed.move_left();
        ed.move_left();
        ed.insert_char('X');
        assert_eq!(ed.text(), "abXcd");
        assert_eq!(ed.cursor(), 3);
        ed.backspace();
        assert_eq!(ed.text(), "abcd");
        ed.delete();
        assert_eq!(ed.text(), "abd");
        ed.move_home();
        assert_eq!(ed.cursor(), 0);
        ed.delete();
        assert_eq!(ed.text(), "bd");
        ed.move_end();
        assert_eq!(ed.cursor(), 2);
        ed.delete();
        assert_eq!(ed.text(), "bd");
    }

    #[test]
    fn combining_emoji_and_double_width_graphemes_move_and_delete_whole() {
        let mut ed = TextEditor::single_line("e\u{0301}👍中");
        assert_eq!(ed.byte_len(), "e\u{0301}👍中".len());
        assert_eq!(ed.window(20).cursor_col, 5);

        ed.move_left();
        assert_eq!(ed.window(20).cursor_col, 3);
        assert_eq!(ed.window(20).at_cursor.as_deref(), Some("中"));

        ed.move_left();
        assert_eq!(ed.window(20).cursor_col, 1);
        assert_eq!(ed.window(20).at_cursor.as_deref(), Some("👍"));

        ed.backspace();
        assert_eq!(ed.text(), "👍中");
        assert_eq!(ed.window(20).cursor_col, 0);

        ed.delete();
        assert_eq!(ed.text(), "中");
        assert_eq!(ed.window(20).cursor_col, 0);

        let mut zwj = TextEditor::single_line("a👨‍👩‍👧‍👦b");
        zwj.move_left();
        zwj.backspace();
        assert_eq!(zwj.text(), "ab");
    }

    #[test]
    fn window_scrolls_without_splitting_double_width_chars() {
        let mut ed = TextEditor::single_line("a中b界c");
        let end = ed.window(4);
        assert_eq!(end.before, "界c");
        assert_eq!(end.at_cursor, None);
        assert_eq!(end.cursor_col, 3);

        ed.move_home();
        let home = ed.window(4);
        assert_eq!(home.before, "");
        assert_eq!(home.at_cursor.as_deref(), Some("a"));
        assert_eq!(home.after, "中b");
        assert_eq!(home.cursor_col, 0);

        ed.move_right();
        let mid = ed.window(4);
        assert_eq!(mid.before, "a");
        assert_eq!(mid.at_cursor.as_deref(), Some("中"));
        assert_eq!(mid.after, "b");
        assert_eq!(mid.cursor_col, 1);
    }

    #[test]
    fn paste_and_typing_stay_within_the_buffer_cap_without_splitting_utf8() {
        let mut ascii = TextEditor::single_line(&"x".repeat(PEER_REPLY_MAX_BYTES + 256));
        assert_eq!(ascii.byte_len(), PEER_REPLY_MAX_BYTES);
        ascii.insert_char('y');
        assert_eq!(ascii.byte_len(), PEER_REPLY_MAX_BYTES);

        let mut wide = TextEditor::single_line(&"中".repeat(PEER_REPLY_MAX_BYTES));
        let expected = PEER_REPLY_MAX_BYTES / "中".len() * "中".len();
        assert_eq!(wide.byte_len(), expected);
        assert!(wide.text().chars().all(|c| c == '中'));
        wide.insert_char('界');
        assert_eq!(wide.byte_len(), expected);

        let mut short = TextEditor::single_line("abcd");
        short.move_home();
        short.move_right();
        short.insert_paste("é中");
        assert_eq!(short.text(), "aé中bcd");
        assert_eq!(short.cursor(), "aé中".len());
    }

    #[test]
    fn paste_filters_hostile_chars_and_respects_multiline_mode() {
        let mut multi = TextEditor::multiline();
        multi.insert_paste("a\x00\x07\x1b\u{202e}\x7f\r\nb\rc\td");
        assert_eq!(multi.text(), "a\nb\nc\td");
        assert_eq!(multi.line_count(), 3);
        assert_eq!(multi.byte_len(), 7);
        assert_eq!(multi.window(20).before, "a↵b↵c d");

        let mut single = TextEditor::single_line("");
        single.insert_paste("a\r\nb\nc\td\x00\u{202e}");
        assert_eq!(single.text(), "a b c d");
        assert_eq!(single.line_count(), 1);
    }
}
