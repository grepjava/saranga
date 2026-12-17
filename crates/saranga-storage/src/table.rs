//! Fixed-width table formatting (`TableOut`), with Unicode box-drawing borders
//! by default and optional ASCII mode (`--ascii`).

use std::io::{self, Write};

pub const LINE_BREAK_CHAR: char = '\n';
pub const LINE_BREAK: &str = "\n";

// Unicode box-drawing characters
pub const BOX_HORIZONTAL: &str = "─";
pub const BOX_VERTICAL: &str = "│";
pub const BOX_TOP_LEFT: &str = "┌";
pub const BOX_TOP_RIGHT: &str = "┐";
pub const BOX_TOP_MID: &str = "┬";
pub const BOX_MID_LEFT: &str = "├";
pub const BOX_MID_RIGHT: &str = "┤";
pub const BOX_MID_MID: &str = "┼";
pub const BOX_BOTTOM_LEFT: &str = "└";
pub const BOX_BOTTOM_RIGHT: &str = "┘";
pub const BOX_BOTTOM_MID: &str = "┴";

/// `TableOut`: columns of fixed width, long cells wrapped onto more lines
/// (indented after the first), optionally centred, rendered with Unicode
/// box-drawing borders or ASCII delimiters.
#[derive(Debug, Clone)]
pub struct TableOut {
    separator: String,
    indentation: usize,
    indentation_string: String,
    column_sizes: Vec<usize>,
    ascii: bool,
}

impl TableOut {
    pub fn new(separator: impl Into<String>, indentation: usize, column_sizes: Vec<usize>) -> Self {
        Self {
            separator: separator.into(),
            indentation,
            indentation_string: " ".repeat(indentation),
            column_sizes,
            ascii: false,
        }
    }

    pub fn is_ascii(&self) -> bool {
        self.ascii
    }

    pub fn set_ascii(&mut self, ascii: bool) -> &mut Self {
        self.ascii = ascii;
        self
    }

    pub fn with_ascii(mut self, ascii: bool) -> Self {
        self.ascii = ascii;
        self
    }

    pub fn column_sizes(&self) -> &[usize] {
        &self.column_sizes
    }

    /// Write the top border: `┌───┬───┐` (no-op in ASCII style).
    pub fn write_top_separator(&self, out: &mut dyn Write) -> io::Result<()> {
        if !self.ascii {
            self.write_box_line(out, BOX_TOP_LEFT, BOX_TOP_MID, BOX_TOP_RIGHT)?;
        }
        Ok(())
    }

    /// Write a middle separator: `├───┼───┤` (or plain dashes in ASCII style).
    pub fn write_separator(&self, out: &mut dyn Write) -> io::Result<()> {
        if self.ascii {
            let mut total_width = self.separator.chars().count() * (self.column_sizes.len() + 1);
            for &column_size in &self.column_sizes {
                total_width += column_size;
            }
            writeln!(out, "{}", "-".repeat(total_width))
        } else {
            self.write_box_line(out, BOX_MID_LEFT, BOX_MID_MID, BOX_MID_RIGHT)
        }
    }

    /// Write the bottom border: `└───┴───┘` (no-op in ASCII style).
    pub fn write_bottom_separator(&self, out: &mut dyn Write) -> io::Result<()> {
        if !self.ascii {
            self.write_box_line(out, BOX_BOTTOM_LEFT, BOX_BOTTOM_MID, BOX_BOTTOM_RIGHT)?;
        }
        Ok(())
    }

    fn write_box_line(
        &self,
        out: &mut dyn Write,
        left: &str,
        mid: &str,
        right: &str,
    ) -> io::Result<()> {
        let mut line = String::new();
        line.push_str(left);
        for (i, &size) in self.column_sizes.iter().enumerate() {
            line.push_str(&BOX_HORIZONTAL.repeat(size));
            line.push_str(if i + 1 < self.column_sizes.len() {
                mid
            } else {
                right
            });
        }
        writeln!(out, "{line}")
    }

    /// Write a row of unsplit cell strings.
    pub fn write_row<S: AsRef<str>>(
        &self,
        out: &mut dyn Write,
        columns: &[S],
        center: Option<&[bool]>,
    ) -> io::Result<()> {
        let split: Vec<Vec<String>> = columns
            .iter()
            .zip(&self.column_sizes)
            .map(|(c, &size)| self.split_line(c.as_ref(), size))
            .collect();
        self.write_split(out, &split, center)
    }

    /// Write a row of pre-split cell lines.
    pub fn write_split(
        &self,
        out: &mut dyn Write,
        split_columns: &[Vec<String>],
        center: Option<&[bool]>,
    ) -> io::Result<()> {
        for line in self.rendered(split_columns, center) {
            writeln!(out, "{line}")?;
        }
        Ok(())
    }

    /// Print the top border to stdout.
    pub fn print_top_separator(&self) {
        let mut out = io::stdout().lock();
        let _ = self.write_top_separator(&mut out);
    }

    /// Print the middle separator to stdout.
    pub fn print_separator(&self) {
        let mut out = io::stdout().lock();
        let _ = self.write_separator(&mut out);
    }

    /// Print the bottom border to stdout.
    pub fn print_bottom_separator(&self) {
        let mut out = io::stdout().lock();
        let _ = self.write_bottom_separator(&mut out);
    }

    /// Print a row of unsplit cell strings to stdout.
    pub fn print<S: AsRef<str>>(&self, columns: &[S], center: Option<&[bool]>) {
        let mut out = io::stdout().lock();
        let _ = self.write_row(&mut out, columns, center);
    }

    /// Print a row of pre-split cell lines to stdout.
    pub fn print_lines(&self, split_columns: &[Vec<String>], center: Option<&[bool]>) {
        let mut out = io::stdout().lock();
        let _ = self.write_split(&mut out, split_columns, center);
    }

    /// Render a row of unsplit cell strings to lines.
    pub fn lines<S: AsRef<str>>(&self, columns: &[S]) -> Vec<String> {
        let split: Vec<Vec<String>> = columns
            .iter()
            .zip(&self.column_sizes)
            .map(|(c, &size)| self.split_line(c.as_ref(), size))
            .collect();
        self.rendered(&split, None)
    }

    /// Render a row of pre-split cell lines.
    pub fn rendered(&self, split_columns: &[Vec<String>], center: Option<&[bool]>) -> Vec<String> {
        let sep = if self.ascii {
            self.separator.as_str()
        } else {
            BOX_VERTICAL
        };
        let mut lines = Vec::new();
        let mut line_number = 0;
        loop {
            let mut has_more_lines = false;
            let mut out = String::from(sep);
            for (column, cells) in split_columns.iter().enumerate() {
                let text = cells.get(line_number).map(String::as_str).unwrap_or("");
                let size = self.column_sizes[column];
                let len = text.chars().count();
                let mut cell = String::new();
                if center.is_some_and(|c| c.get(column).copied().unwrap_or(false))
                    && !text.is_empty()
                {
                    cell.push_str(&" ".repeat(size.saturating_sub(len) / 2));
                }
                cell.push_str(text);
                if line_number + 1 < cells.len() {
                    has_more_lines = true;
                }
                let mut cell_len = cell.chars().count();
                while cell_len < size {
                    cell.push(' ');
                    cell_len += 1;
                }
                out.push_str(&cell);
                out.push_str(sep);
            }
            lines.push(out);
            line_number += 1;
            if !has_more_lines {
                break;
            }
        }
        lines
    }

    /// `TableOut.splitLine`: split on explicit `\n`, then wrap each segment
    /// preferring non-alphanumeric natural breakpoints in the second half.
    pub fn split_line(&self, column: &str, size: usize) -> Vec<String> {
        let mut cells = Vec::new();
        let mut first_segment = true;
        for segment in column.split(LINE_BREAK_CHAR) {
            self.split_segment(segment, size, &mut cells, first_segment);
            first_segment = false;
        }
        cells
    }

    fn split_segment(
        &self,
        segment: &str,
        size: usize,
        cells: &mut Vec<String>,
        first_segment: bool,
    ) {
        if segment.is_empty() {
            cells.push(String::new());
            return;
        }

        let chars: Vec<char> = segment.chars().collect();
        let mut position = 0;
        while position < chars.len() {
            let (indent_used, indent_str) =
                if (position == 0 && first_segment) || self.indentation == 0 {
                    (0, "")
                } else {
                    (self.indentation, self.indentation_string.as_str())
                };
            let available = size.saturating_sub(indent_used).max(1);
            let remaining = chars.len() - position;

            if remaining <= available {
                let tail: String = chars[position..].iter().collect();
                cells.push(format!("{indent_str}{tail}"));
                break;
            }

            let hard_break = available;
            let mut natural_break = None;
            for i in (available / 2..hard_break).rev() {
                if !chars[position + i].is_alphanumeric() {
                    natural_break = Some(i + 1);
                    break;
                }
            }

            let split_at = natural_break.unwrap_or(hard_break);
            let slice: String = chars[position..position + split_at].iter().collect();
            cells.push(format!("{indent_str}{slice}"));
            position += split_at;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_string() {
        let t = TableOut::new("|", 0, vec![10, 3, 3]);
        assert_eq!(
            t.split_line("1234554321321", 5),
            vec!["12345", "54321", "321"]
        );
    }

    #[test]
    fn natural_split() {
        let big_cell = format!("Thisisbigbig {}", "short ".repeat(10));
        let t = TableOut::new("|", 0, vec![10, 3, 3]);
        let lines = t.split_line(&big_cell, 14);
        assert!(lines.len() > 1);
        for line in &lines[1..] {
            assert!(line.starts_with("short "), "unexpected line: {line:?}");
        }
    }

    #[test]
    fn split_string_indented() {
        let t = TableOut::new("|", 2, vec![10, 3, 3]);
        assert_eq!(
            t.split_line("1234532132", 5),
            vec!["12345", "  321", "  32"]
        );
    }

    #[test]
    fn split_line_explicit_breaks() {
        let t = TableOut::new("|", 0, vec![20]);
        assert_eq!(t.split_line("\nhello", 20), vec!["", "hello"]);
        assert_eq!(t.split_line("hello\n", 20), vec!["hello", ""]);
        assert_eq!(t.split_line("a\nb\nc", 20), vec!["a", "b", "c"]);
        assert_eq!(t.split_line("abc\ndefgh", 10), vec!["abc", "defgh"]);
        assert_eq!(
            t.split_line("1234567890\nabcde", 5),
            vec!["12345", "67890", "abcde"]
        );

        let indented = TableOut::new("|", 2, vec![10]);
        assert_eq!(
            indented.split_line("hello\nworld", 10),
            vec!["hello", "  world"]
        );
    }

    #[test]
    fn box_drawing_characters() {
        let mut buf = Vec::new();
        let t = TableOut::new("|", 0, vec![5, 5]);
        t.write_top_separator(&mut buf).unwrap();
        t.write_row(&mut buf, &["Col1", "Col2"], None).unwrap();
        t.write_separator(&mut buf).unwrap();
        t.write_row(&mut buf, &["r1c1", "r1c2"], None).unwrap();
        t.write_bottom_separator(&mut buf).unwrap();

        let out = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 5);
        assert_eq!(lines[0], "┌─────┬─────┐");
        assert_eq!(lines[1], "│Col1 │Col2 │");
        assert_eq!(lines[2], "├─────┼─────┤");
        assert_eq!(lines[3], "│r1c1 │r1c2 │");
        assert_eq!(lines[4], "└─────┴─────┘");
    }

    #[test]
    fn ascii_mode() {
        let mut buf = Vec::new();
        let t = TableOut::new("|", 0, vec![5, 5]).with_ascii(true);
        t.write_top_separator(&mut buf).unwrap();
        t.write_row(&mut buf, &["Col1", "Col2"], None).unwrap();
        t.write_separator(&mut buf).unwrap();
        t.write_row(&mut buf, &["r1c1", "r1c2"], None).unwrap();
        t.write_bottom_separator(&mut buf).unwrap();

        let out = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], "|Col1 |Col2 |");
        assert_eq!(lines[1], "-------------");
        assert_eq!(lines[2], "|r1c1 |r1c2 |");
    }
}
