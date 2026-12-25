//! Reads the text of the statements in `sqlite_master`, as far as needed to find names in it.

use std::ops::Range;

use crate::sql_name::quoted;

/// A name, string, number or single character. Spaces and comments are left out.
#[derive(Debug, PartialEq)]
pub(crate) struct Token {
    /// The text without its quotes
    pub text: String,
    /// The opening quote, if it has one
    pub quote: Option<char>,
    /// Where it is in the SQL, in bytes
    pub range: Range<usize>,
}

impl Token {
    /// Whether this is `name`, which SQLite compares without case.
    pub fn is(&self, name: &str) -> bool {
        self.text.eq_ignore_ascii_case(name)
    }
}

/// Splits SQL text the way SQLite does.
pub(crate) fn tokens(sql: &str) -> Vec<Token> {
    let mut found = Vec::new();
    let mut start = 0;
    while let Some(first) = sql[start..].chars().next() {
        let rest = &sql[start..];
        let length = match first {
            c if c.is_ascii_whitespace() => c.len_utf8(),
            '-' if rest.starts_with("--") => rest.find('\n').unwrap_or(rest.len()),
            '/' if rest.starts_with("/*") => rest[2..].find("*/").map_or(rest.len(), |end| end + 4),
            '\'' | '"' | '`' | '[' => {
                let (length, text) = quoted_text(rest, first);
                found.push(Token {
                    text,
                    quote: Some(first),
                    range: start..start + length,
                });
                length
            }
            c => {
                let length = if is_name_char(c) {
                    rest.find(|c| !is_name_char(c)).unwrap_or(rest.len())
                } else {
                    c.len_utf8()
                };
                found.push(Token {
                    text: rest[..length].to_string(),
                    quote: None,
                    range: start..start + length,
                });
                length
            }
        };
        start += length;
    }
    found
}

fn is_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
}

/// The length of the quoted text that `sql` starts with, and the text itself. A doubled quote stands for one.
fn quoted_text(sql: &str, open: char) -> (usize, String) {
    let close = if open == '[' { ']' } else { open };
    let mut text = String::new();
    let mut chars = sql.char_indices().skip(1).peekable();
    while let Some((at, c)) = chars.next() {
        if c != close {
            text.push(c);
        } else if open != '[' && chars.next_if(|(_, next)| *next == close).is_some() {
            text.push(close);
        } else {
            return (at + 1, text);
        }
    }
    (sql.len(), text)
}

/// `sql` with the name `to` in place of each name `from`. Strings are left alone, but not a table name in single
/// quotes, which SQLite accepts too.
pub(crate) fn rename(sql: &str, from: &str, to: &str) -> String {
    let mut renamed = String::with_capacity(sql.len());
    let mut copied = 0;
    let mut names_table = false;
    for token in tokens(sql) {
        if token.is(from) && (token.quote != Some('\'') || names_table) {
            renamed.push_str(&sql[copied..token.range.start]);
            renamed.push_str(&quoted(to));
            copied = token.range.end;
        }
        names_table = token.quote.is_none()
            && ["FROM", "JOIN", "INTO", "UPDATE", "."]
                .iter()
                .any(|before| token.is(before));
    }
    renamed.push_str(&sql[copied..]);
    renamed
}

/// Whether `sql` creates a compressed table that keeps its rows in `raw_table`.
pub(crate) fn is_compressed_table(sql: &str, raw_table: &str) -> bool {
    let tokens = tokens(sql);
    let [
        create,
        r#virtual,
        table,
        _name,
        using,
        module,
        open,
        storage,
        comma,
        ..,
    ] = tokens.as_slice()
    else {
        return false;
    };
    [
        (create, "CREATE"),
        (r#virtual, "VIRTUAL"),
        (table, "TABLE"),
        (using, "USING"),
        (module, "zstd"),
        (open, "("),
        (storage, raw_table),
        (comma, ","),
    ]
    .iter()
    .all(|(token, expected)| token.quote.is_none() && token.is(expected))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(sql: &str) -> Vec<String> {
        tokens(sql).into_iter().map(|t| t.text).collect()
    }

    #[test]
    fn test_tokens() {
        assert_eq!(
            texts("SELECT a.\"b\"\"c\", [d e],`f`, 'it''s' -- new.x\n/* new.y */+é1"),
            [
                "SELECT", "a", ".", "b\"c", ",", "d e", ",", "f", ",", "it's", "+", "é1"
            ]
        );
    }

    #[test]
    fn test_rename() {
        assert_eq!(
            rename("SELECT é.a, 'b' FROM [b] é, B, bb, x.\"b\" -- b", "b", "to"),
            "SELECT é.a, 'b' FROM \"to\" é, \"to\", bb, x.\"to\" -- b"
        );
        assert_eq!(
            rename("SELECT 'b' FROM 'b' JOIN main.'B' ON x = 'b'", "b", "to"),
            "SELECT 'b' FROM \"to\" JOIN main.\"to\" ON x = 'b'"
        );
    }

    #[test]
    fn test_text_that_ends_early() {
        for sql in ["", "'", "'a", "\"a\"\"", "[a", "/*", "/* a", "--", "'é"] {
            tokens(sql);
        }
        assert_eq!(texts("/*/ a */b"), ["b"]);
    }
}
