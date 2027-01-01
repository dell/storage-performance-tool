//! What a scenario can do with its item files. Each tool works like the
//! program of the same name, and none of them starts a program.
use super::files::{self, Target};
use regex_lite::Regex;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

/// `split` names its files aa to yz. GNU goes on with longer names.
const PARTS: usize = 25 * 26;

pub(super) enum Tool<'a> {
    Cat(Vec<&'a str>),
    Copy(&'a str, &'a str),
    Move(&'a str, &'a str),
    /// Only with `force` may a file be missing.
    Remove(Vec<&'a str>, bool),
    Shuffle(&'a str),
    Split {
        file: &'a str,
        lines: u64,
        prefix: &'a str,
    },
    /// All lines without a match.
    Filter(Regex, &'a str),
}

pub(super) struct Input<'a> {
    name: &'a str,
    file: File,
    cancel: &'a AtomicBool,
}

impl Read for Input<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(io::Error::other(crate::CANCELLED));
        }
        self.file.read(buffer)
    }
}

/// Where the output of a command goes. Only once all of its files are open and
/// none of them is an input, it may lose what it has.
pub(super) struct Outputs<'a> {
    home: &'a Path,
    /// Those that get nothing, and whether they keep what they have.
    silent: Vec<(Target, bool)>,
}

impl<'a> Outputs<'a> {
    pub(super) fn new(home: &'a Path) -> Self {
        let silent = Vec::new();
        Self { home, silent }
    }

    pub(super) fn add(&mut self, path: &Path, append: bool) -> Result<(), String> {
        self.silent.push((files::create(self.home, path)?, append));
        Ok(())
    }

    fn check(&self, inputs: &[Input], target: &Target) -> Result<(), String> {
        match inputs.iter().find(|one| files::same(&one.file, target)) {
            Some(input) => Err(format!("{} is input and output of a command", input.name)),
            None => Ok(()),
        }
    }

    pub(super) fn begin(&mut self, inputs: &[Input]) -> Result<(), String> {
        let mut silent = self.silent.iter();
        silent.try_for_each(|(target, _)| self.check(inputs, target))?;
        let mut silent = self.silent.drain(..);
        silent.try_for_each(|(target, append)| target.begin(append).map(drop))
    }

    fn create(
        &mut self,
        path: &Path,
        append: bool,
        inputs: &[Input],
    ) -> Result<BufWriter<File>, String> {
        let target = files::create(self.home, path)?;
        self.check(inputs, &target)?;
        self.begin(inputs)?;
        Ok(BufWriter::new(target.begin(append)?))
    }
}

impl<'a> Tool<'a> {
    pub(super) fn parse(args: &[&'a str]) -> Result<Self, String> {
        let options = args.iter().skip(1).filter(|arg| arg.starts_with('-'));
        let plain = options.count() == 0;
        Ok(match args {
            ["rm", "-f", paths @ ..] if !paths.is_empty() => {
                let csv = |path: &&str| Path::new(path).extension().is_some_and(|ext| ext == "csv");
                if !paths.iter().all(csv) {
                    return Err("cleanup is restricted to scenario CSV files".into());
                }
                Self::Remove(paths.to_vec(), true)
            }
            ["rm", paths @ ..] if plain && !paths.is_empty() => Self::Remove(paths.to_vec(), false),
            ["cat", paths @ ..] if plain && !paths.is_empty() => Self::Cat(paths.to_vec()),
            ["cp", from, to] if plain => Self::Copy(from, to),
            ["mv", from, to] if plain => Self::Move(from, to),
            ["shuf", file] if plain => Self::Shuffle(file),
            ["split", "-l", lines, file, prefix @ ..] if prefix.len() < 2 => {
                let lines = lines.parse().ok().filter(|lines| *lines > 0);
                Self::Split {
                    file,
                    lines: lines.ok_or("split -l needs a number of lines")?,
                    prefix: prefix.first().unwrap_or(&"x"),
                }
            }
            ["sed", "-r" | "-E", script, file] => Self::Filter(pattern(script, true)?, file),
            ["sed", script, file] => Self::Filter(pattern(script, false)?, file),
            _ => {
                return Err("unsupported scenario command (allowed: sleep, echo, rm, cat, cp, mv, shuf, split -l, sed /REGEX/d)".into());
            }
        })
    }

    /// Whether its standard output is the result.
    pub(super) fn writes(&self) -> bool {
        matches!(self, Self::Cat(_) | Self::Shuffle(_) | Self::Filter(..))
    }

    /// `output` is where its standard output goes, and whether that keeps what
    /// it has. Paths are relative to `cwd`, except `output`.
    pub(super) fn run(
        self,
        cwd: &Path,
        output: Option<(&Path, bool)>,
        mut outputs: Outputs,
        cancel: &AtomicBool,
    ) -> Result<(), String> {
        let home = outputs.home;
        let open = |name| {
            let file = files::open(home, &cwd.join(name))?;
            Ok::<_, String>(Input { name, file, cancel })
        };
        let result = || {
            let (path, append) = output.ok_or("a command needs a file for its output")?;
            Ok::<_, String>((path, append))
        };
        match self {
            Self::Remove(paths, force) => {
                outputs.begin(&[])?;
                for path in paths {
                    if !files::remove(home, &cwd.join(path))? && !force {
                        return Err(format!("cannot remove {path}: there is no such file"));
                    }
                }
            }
            Self::Move(from, to) => {
                if !outputs.silent.is_empty() {
                    outputs.begin(&[open(from)?])?;
                }
                files::rename(home, &cwd.join(from), &cwd.join(to))?;
            }
            Self::Copy(from, to) => {
                let inputs = [open(from)?];
                let output = outputs.create(&cwd.join(to), false, &inputs)?;
                pour(inputs, output)?;
            }
            Self::Cat(paths) => {
                let (path, append) = result()?;
                let inputs = paths.into_iter().map(open);
                let inputs = inputs.collect::<Result<Vec<_>, _>>()?;
                let output = outputs.create(path, append, &inputs)?;
                pour(inputs, output)?;
            }
            Self::Shuffle(name) => {
                let (path, append) = result()?;
                let mut input = open(name)?;
                let mut text = Vec::new();
                let all = input.read_to_end(&mut text);
                all.map_err(|e| failed(name, e))?;
                let mut output = outputs.create(path, append, &[input])?;
                let mut lines: Vec<_> = text.split_inclusive(|c| *c == b'\n').collect();
                fastrand::shuffle(&mut lines);
                let written = lines.into_iter().try_for_each(|one| line(one, &mut output));
                written.and_then(|()| output.flush()).map_err(unwritten)?;
            }
            Self::Filter(pattern, name) => {
                let (path, append) = result()?;
                let input = open(name)?;
                let mut output = outputs.create(path, append, std::slice::from_ref(&input))?;
                let mut input = BufReader::new(input);
                let mut text = String::new();
                while input.read_line(&mut text).map_err(|e| failed(name, e))? > 0 {
                    if !pattern.is_match(text.trim_end_matches('\n')) {
                        line(text.as_bytes(), &mut output).map_err(unwritten)?;
                    }
                    text.clear();
                }
                output.flush().map_err(unwritten)?;
            }
            Self::Split {
                file: name,
                lines,
                prefix,
            } => {
                let mut input = BufReader::new(open(name)?);
                outputs.begin(std::slice::from_ref(input.get_ref()))?;
                let mut part = 0;
                while !input.fill_buf().map_err(|e| failed(name, e))?.is_empty() {
                    if part == PARTS {
                        return Err(format!("split makes at most {PARTS} files"));
                    }
                    let letter = |n: usize| char::from(b'a' + n as u8);
                    let path = format!("{prefix}{}{}", letter(part / 26), letter(part % 26));
                    let inputs = std::slice::from_ref(input.get_ref());
                    let mut output = outputs.create(&cwd.join(path), false, inputs)?;
                    let mut line = Vec::new();
                    for _ in 0..lines {
                        line.clear();
                        let read = input.read_until(b'\n', &mut line);
                        if read.map_err(|e| failed(name, e))? == 0 {
                            break;
                        }
                        output.write_all(&line).map_err(unwritten)?;
                    }
                    output.flush().map_err(unwritten)?;
                    part += 1;
                }
            }
        }
        Ok(())
    }
}

fn failed(name: &str, error: io::Error) -> String {
    format!("cannot read {name}: {error}")
}

fn unwritten(error: io::Error) -> String {
    format!("cannot write the output of a command: {error}")
}

fn pour<'a>(
    inputs: impl IntoIterator<Item = Input<'a>>,
    mut output: impl Write,
) -> Result<(), String> {
    for mut input in inputs {
        io::copy(&mut input, &mut output).map_err(|e| failed(input.name, e))?;
    }
    output.flush().map_err(unwritten)
}

/// The last line of a file can lack its end.
fn line(text: &[u8], output: &mut impl Write) -> io::Result<()> {
    output.write_all(text)?;
    match text.ends_with(b"\n") {
        true => Ok(()),
        false => output.write_all(b"\n"),
    }
}

/// The expression of a sed script that deletes lines. In a basic one, a
/// backslash makes the operators of the extended ones.
fn pattern(script: &str, extended: bool) -> Result<Regex, String> {
    let refused = || format!("unsupported sed script {script}, only /REGEX/d is known");
    let inner = script.strip_prefix('/').and_then(|s| s.strip_suffix("/d"));
    let mut rest = inner.ok_or_else(refused)?.chars().peekable();
    let mut out = String::new();
    // Nothing that an operator could repeat.
    let mut fresh = true;
    while let Some(c) = rest.next() {
        let (c, escaped) = match c {
            '/' => return Err(refused()),
            '\\' => (rest.next().ok_or_else(refused)?, true),
            c => (c, false),
        };
        // Names of classes and references to groups differ between programs.
        if escaped && c.is_ascii_alphanumeric() {
            return Err(refused());
        }
        let special = "(){}|+?".contains(c);
        let operator = if special {
            escaped != extended
        } else {
            !escaped
        };
        let was_fresh = std::mem::replace(&mut fresh, operator && "(|^".contains(c));
        match c {
            '[' if operator => {
                out.push('[');
                let mut first = true;
                loop {
                    let c = rest.next().ok_or_else(refused)?;
                    match c {
                        ']' if !first => break,
                        '^' if first => {
                            out.push('^');
                            continue;
                        }
                        // Two of these are an operator in some programs.
                        '[' | ']' | '\\' | '&' | '~' | '/' => return Err(refused()),
                        c => out.push(c),
                    }
                    first = false;
                }
                out.push(']');
            }
            '{' if operator => {
                let mut bounds = String::new();
                loop {
                    match rest.next().ok_or_else(refused)? {
                        '\\' if !extended && rest.next() == Some('}') => break,
                        '}' if extended => break,
                        c if c == ',' || c.is_ascii_digit() => bounds.push(c),
                        _ => return Err(refused()),
                    }
                }
                let zero = if bounds.starts_with(',') { "0" } else { "" };
                out.push_str(&format!("{{{zero}{bounds}}}"));
            }
            '*' | '+' | '?' if operator && was_fresh => return Err(refused()),
            '(' | ')' | '|' | '+' | '?' | '*' | '.' | '^' | '$' if operator => out.push(c),
            c => out.push_str(&regex_lite::escape(c.encode_utf8(&mut [0; 4]))),
        }
    }
    Regex::new(&out).map_err(|_| refused())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sed_script_keeps_its_meaning() {
        let matches =
            |script: &str, extended, line: &str| pattern(script, extended).unwrap().is_match(line);
        // Those that have been seen in archives.
        assert!(matches(r"/^.\{6\}./d", false, "1234567"));
        assert!(!matches(r"/^.\{6\}./d", false, "123456"));
        assert!(matches(r"/^.{,45}$/d", true, &"a".repeat(45)));
        assert!(!matches(r"/^.{,45}$/d", true, &"a".repeat(46)));
        // An operator of one kind is a plain character of the other.
        assert!(matches(r"/a{2}(b|c)+/d", false, "a{2}(b|c)+"));
        assert!(matches(r"/a\{2\}\(b\|c\)\+$/d", false, "aabc"));
        assert!(matches(r"/a\{2\}\.$/d", true, "a{2}."));
        assert!(matches(r"/[^a-c.]x/d", false, "dx") && !matches(r"/[^a-c.]x/d", false, ".x"));
        for script in [
            "p",
            "1d",
            "/a/p",
            "/a/,/b/d",
            "s/a/b/",
            "/a/dw x",
            r"/\d/d",
            r"/\(a\)\1/d",
            "/*a/d",
            "/[a/d",
            "/[[:alpha:]]/d",
            r"/a\{x\}/d",
            "/a\\/d",
            "//x/d",
        ] {
            assert!(pattern(script, false).is_err(), "{script}");
        }
    }
}
