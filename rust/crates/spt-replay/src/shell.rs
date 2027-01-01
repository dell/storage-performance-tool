//! The little of a shell that archived commands need. Everything else is
//! refused, as a replay starts no shell.

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Word {
    Text(String),
    /// The end of a command.
    End,
    /// The next word is the file for the output, which keeps its content.
    Append,
    /// The same with a file that starts again.
    Replace,
}

/// Split a line into words as a shell does after it has put in the variables.
/// None if it uses anything else of a shell.
pub(crate) fn words(line: &str) -> Option<Vec<Word>> {
    let mut words = Vec::new();
    let mut word = None::<String>;
    let mut rest = line.chars().peekable();
    while let Some(c) = rest.next() {
        if c.is_whitespace() || ";>#".contains(c) {
            // Only such a sign at the start of a word begins a comment.
            if c == '#' && word.is_some() {
                word.get_or_insert_default().push(c);
                continue;
            }
            // `2>` is the output for errors.
            let digits = |word: &String| word.chars().all(|c| c.is_ascii_digit());
            if c == '>' && word.as_ref().is_some_and(digits) {
                return None;
            }
            words.extend(word.take().map(Word::Text));
            match c {
                ';' | '\n' => words.push(Word::End),
                '>' if rest.next_if_eq(&'>').is_some() => words.push(Word::Append),
                '>' => words.push(Word::Replace),
                '#' => while rest.next_if(|c| *c != '\n').is_some() {},
                _ => {}
            }
            continue;
        }
        let word = word.get_or_insert_default();
        match c {
            '\'' => loop {
                match rest.next()? {
                    '\'' => break,
                    c => word.push(c),
                }
            },
            '"' => loop {
                match rest.next()? {
                    '"' => break,
                    '`' => return None,
                    '\\' => match rest.next()? {
                        c @ ('"' | '\\' | '$' | '`') => word.push(c),
                        c => word.extend(['\\', c]),
                    },
                    c => word.push(c),
                }
            },
            '|' | '&' | '<' | '(' | ')' | '`' | '\\' | '*' | '?' | '[' | '~' => return None,
            c => word.push(c),
        }
    }
    words.extend(word.map(Word::Text));
    Some(words)
}

/// One command without its variables.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Line {
    pub argv: Vec<String>,
    pub cwd: Option<String>,
    /// The file for its output, and whether that keeps its content.
    pub output: Option<(String, bool)>,
    pub times: u32,
}

/// The commands of a line, which follow each other. None if it is more than that.
pub(crate) fn commands(line: &str) -> Option<Vec<Line>> {
    let words = words(line)?;
    let parts = words.split(|word| *word == Word::End);
    let parts: Vec<_> = parts.filter(|part| !part.is_empty()).collect();
    let text = |word: &Word| match word {
        Word::Text(text) => Some(text.clone()),
        _ => None,
    };
    let is = |word: Option<&Word>, name: &str| word == Some(&Word::Text(name.into()));
    let mut cwd = None;
    let mut all = Vec::new();
    let mut parts = parts.into_iter().peekable();
    if let Some([_, dir]) = parts.next_if(|part| is(part.first(), "cd")) {
        cwd = Some(text(dir)?);
    }
    while let Some(mut part) = parts.next() {
        let mut times = 1;
        if is(part.first(), "for") {
            let [_, _, key, range] = part else {
                return None;
            };
            let range = text(range).filter(|_| is(Some(key), "in"))?;
            let end = range.strip_prefix("{1..")?.strip_suffix('}')?;
            times = end.parse().ok().filter(|n| *n > 0)?;
            part = parts.next()?.strip_prefix(&[Word::Text("do".into())])?;
            parts.next_if(|part| part.len() == 1 && is(part.first(), "done"))?;
        }
        let (argv, output) = match part {
            [argv @ .., Word::Append, file] => (argv, Some((text(file)?, true))),
            [argv @ .., Word::Replace, file] => (argv, Some((text(file)?, false))),
            argv => (argv, None),
        };
        let argv = argv.iter().map(text).collect::<Option<Vec<_>>>()?;
        // The directory can only change before the first command.
        if matches!(argv.first().map(String::as_str), None | Some("cd" | "for")) {
            return None;
        }
        all.push(Line {
            argv,
            cwd: cwd.clone(),
            output,
            times,
        });
    }
    (!all.is_empty()).then_some(all)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(argv: &[&str], output: Option<(&str, bool)>) -> Line {
        Line {
            argv: argv.iter().map(|arg| (*arg).to_owned()).collect(),
            cwd: None,
            output: output.map(|(path, append)| (path.to_owned(), append)),
            times: 1,
        }
    }

    #[test]
    fn lines_of_archives_are_read() {
        let sed = r#"cd /log/a;sed '/^.\{49\}./d' x > "y"; sed -r '/^.{,45}$/d' y >x;"#;
        let here = |line: Line| Line {
            cwd: Some("/log/a".into()),
            ..line
        };
        let first = line(&["sed", r"/^.\{49\}./d", "x"], Some(("y", false)));
        let second = line(&["sed", "-r", "/^.{,45}$/d", "y"], Some(("x", false)));
        assert_eq!(commands(sed), Some(vec![here(first), here(second)]));
        let copies = Line {
            times: 12,
            ..line(&["cat", "a"], Some(("b", true)))
        };
        let text = "for i in {1..12}; do cat a >>b; done # enough";
        assert_eq!(commands(text), Some(vec![copies]));
        let all = commands("split -l 5 a\nmv xaa b").unwrap();
        assert_eq!(
            all,
            [
                line(&["split", "-l", "5", "a"], None),
                line(&["mv", "xaa", "b"], None)
            ]
        );
    }

    #[test]
    fn other_lines_are_refused() {
        for text in [
            "",
            "cd a",
            "cat a | sort",
            "cat a && rm a",
            "cat a &",
            "cat $(ls)",
            "cat `ls`",
            "cat \"`ls`\"",
            "rm *",
            "rm a?",
            "rm [ab]",
            "rm ~/a",
            "cat < a",
            "cat 'a",
            "cat a\\ b",
            "cat a 2>/dev/null",
            "cat a >",
            "cat a > b c",
            "> a",
            "cat a; cd b; cat c",
            "for i in 1 2; do cat a; done",
            "for i in {1..0}; do cat a; done",
            "for i in {1..2}; do cat a; cat b; done",
            "for i in {1..2}; do cat a",
        ] {
            assert_eq!(commands(text), None, "{text}");
        }
    }
}
