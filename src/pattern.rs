//! Redis' glob-style pattern matching, as its `stringmatchlen`.

/// Whether `string` matches `pattern`, with Redis' rules: `*`, `?`,
/// `[...]` with `^` and ranges, and `\` escapes. With `nocase`, ASCII
/// letters match either case.
#[must_use]
pub fn string_match(pattern: &[u8], string: &[u8], nocase: bool) -> bool {
    let mut skip_longer = false;
    matches(pattern, string, nocase, &mut skip_longer, 0)
}

fn matches(mut p: &[u8], mut s: &[u8], nocase: bool, skip_longer: &mut bool, nesting: u32) -> bool {
    // Protection against abusive patterns, as in Redis.
    if nesting > 1000 {
        return false;
    }
    let fold = |c: u8| if nocase { c.to_ascii_lowercase() } else { c };
    while !p.is_empty() && !s.is_empty() {
        match p[0] {
            b'*' => {
                while p.len() > 1 && p[1] == b'*' {
                    p = &p[1..];
                }
                if p.len() == 1 {
                    return true;
                }
                while !s.is_empty() {
                    if matches(&p[1..], s, nocase, skip_longer, nesting + 1) {
                        return true;
                    }
                    // The rest matched nowhere, so a longer match for an
                    // earlier `*` cannot help either.
                    if *skip_longer {
                        return false;
                    }
                    s = &s[1..];
                }
                *skip_longer = true;
                return false;
            }
            b'?' => s = &s[1..],
            b'[' => {
                p = &p[1..];
                let not = p.first() == Some(&b'^');
                if not {
                    p = &p[1..];
                }
                let mut matched = false;
                // An unterminated class ends with the pattern.
                while let Some(&c) = p.first() {
                    if c == b']' {
                        break;
                    }
                    if c == b'\\' && p.len() >= 2 {
                        p = &p[1..];
                        matched |= p[0] == s[0];
                    } else if p.len() >= 3 && p[1] == b'-' {
                        let (start, end) = (p[0].min(p[2]), p[0].max(p[2]));
                        matched |= (fold(start)..=fold(end)).contains(&fold(s[0]));
                        p = &p[2..];
                    } else {
                        matched |= fold(c) == fold(s[0]);
                    }
                    p = &p[1..];
                }
                if matched == not {
                    return false;
                }
                s = &s[1..];
            }
            b'\\' if p.len() >= 2 => {
                p = &p[1..];
                if fold(p[0]) != fold(s[0]) {
                    return false;
                }
                s = &s[1..];
            }
            c => {
                if fold(c) != fold(s[0]) {
                    return false;
                }
                s = &s[1..];
            }
        }
        p = p.get(1..).unwrap_or_default();
        if s.is_empty() {
            while p.first() == Some(&b'*') {
                p = &p[1..];
            }
            break;
        }
    }
    p.is_empty() && s.is_empty()
}

#[cfg(test)]
mod tests {
    use super::string_match;

    fn m(pattern: &str, string: &str) -> bool {
        string_match(pattern.as_bytes(), string.as_bytes(), false)
    }

    #[test]
    fn stars_and_question_marks() {
        assert!(m("*", "anything"));
        assert!(m("z**", "zadd"));
        assert!(m("h?llo", "hello"));
        assert!(!m("h?llo", "hllo"));
        assert!(m("a*b*c", "aXXbYYc"));
        assert!(!m("a*b*c", "aXXbYY"));
        assert!(m("abc*", "abc"));
        assert!(!m("", "a"));
        assert!(m("", ""));
    }

    #[test]
    fn classes_negation_and_ranges() {
        assert!(m("[^z]*", "get"));
        assert!(!m("[^z]*", "zadd"));
        assert!(m("h[a-e]llo", "hello"));
        assert!(m("h[e-a]llo", "hello"));
        assert!(!m("h[^e]llo", "hello"));
        assert!(m("[\\]]", "]"));
        // An unterminated class takes the rest of the pattern.
        assert!(m("[ab", "a"));
        assert!(!m("[ab", "c"));
    }

    #[test]
    fn escapes() {
        assert!(m("a\\*b", "a*b"));
        assert!(!m("a\\*b", "axb"));
        assert!(m("a\\", "a\\"));
    }

    #[test]
    fn nocase_folds_ascii_letters() {
        assert!(string_match(b"CONF*", b"config|get", true));
        assert!(string_match(b"[A-C]*", b"config", true));
        assert!(!string_match(b"CONF*", b"config", false));
    }
}
