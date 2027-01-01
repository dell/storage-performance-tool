//! Options of `spt update`.
use super::args::Environment;
use clap::{CommandFactory, Parser};
use std::{path::PathBuf, time::Duration};

#[derive(Parser)]
#[command(
    bin_name = "spt update",
    args_override_self = true,
    about = "Replace this executable with that of the latest release on GitHub, once its checksum is right. Exits 10 if --check finds a newer one."
)]
struct Flags {
    /// Only tell whether there is a newer release.
    #[arg(long)]
    check: bool,
    /// Consider prereleases too.
    #[arg(long)]
    pre: bool,
    /// Do not ask first.
    #[arg(short, long)]
    yes: bool,
    /// Time limit for the list of releases, and for the download.
    #[arg(long, default_value = "30s", value_name = "DURATION")]
    timeout: String,
    /// Write the executable to this file and replace nothing else.
    #[arg(long, value_name = "FILE")]
    output: Option<PathBuf>,
    /// GitHub token for a higher rate limit. Prefer SPT_GITHUB_TOKEN or GITHUB_TOKEN.
    #[arg(long, value_name = "TOKEN")]
    token: Option<String>,
}

pub fn help() -> String {
    Flags::command().render_long_help().to_string()
}

pub struct Update {
    pub check: bool,
    pub pre: bool,
    pub yes: bool,
    pub timeout: Duration,
    pub output: Option<PathBuf>,
    pub token: Option<Token>,
}

pub struct Token {
    pub value: String,
    /// Where it comes from.
    pub name: &'static str,
    /// The user wants this command to use it.
    pub explicit: bool,
}

/// Takes argv after the executable name, including "update". Errors are safe
/// to print and indicate an argument error (exit 2).
pub fn parse(args: &[String]) -> Result<Update, String> {
    resolve(args, &Environment::load()?)
}

fn resolve(args: &[String], env: &Environment) -> Result<Update, String> {
    let flags = Flags::try_parse_from(args);
    let flags = flags.map_err(|e| super::refused(&e, &Flags::command(), "update"))?;
    let output = flags.output;
    if flags.check && output.is_some() {
        return Err("--check cannot be combined with --output".into());
    }
    if flags.check && flags.yes {
        return Err("--check cannot be combined with --yes".into());
    }
    if output
        .as_ref()
        .is_some_and(|path| path.file_name().is_none())
    {
        return Err("--output must name a file".into());
    }
    let timeout = super::delete::duration("--timeout", &flags.timeout)?;
    let timeout = u64::try_from(timeout).ok().filter(|nanos| *nanos > 0);
    let timeout = timeout.ok_or("--timeout must be positive")?;
    let given = flags.token.as_deref().map(str::trim);
    let given = given.filter(|token| !token.is_empty());
    let fits = |token: &str| token.bytes().all(|b| b.is_ascii_graphic());
    if !given.is_none_or(fits) {
        return Err("the GitHub token of --token has invalid characters".into());
    }
    let given = given.map(|token| (token, "--token", true));
    let token = given.or_else(|| {
        let mut names = ["SPT_GITHUB_TOKEN", "GITHUB_TOKEN"].into_iter();
        names.find_map(|name| {
            let token = env.get(name).filter(|token| fits(token))?;
            Some((token, name, false))
        })
    });
    let token = token.map(|(value, name, explicit)| Token {
        value: value.to_owned(),
        name,
        explicit,
    });
    Ok(Update {
        check: flags.check,
        pre: flags.pre,
        yes: flags.yes,
        timeout: Duration::from_nanos(timeout),
        output,
        token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_that_contradict_each_other_are_refused() {
        let parse = |line: &str, env: &[(&str, &str)]| {
            let args: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
            let env = env.iter();
            let env = env.map(|(key, value)| ((*key).to_owned(), (*value).to_owned()));
            resolve(&args, &Environment(env.collect()))
        };
        for (line, error) in [
            (
                "update --check --output x",
                "--check cannot be combined with --output",
            ),
            ("update --check -y", "--check cannot be combined with --yes"),
            ("update --timeout 0s", "--timeout must be positive"),
            ("update --timeout=-1s", "--timeout must be positive"),
            (
                "update --timeout 30",
                "invalid --timeout. Use a duration such as 30s or 1m30s",
            ),
            ("update --output ..", "--output must name a file"),
            (
                "update secret",
                "invalid update arguments, see spt update --help",
            ),
            (
                "update --token a\u{e4}",
                "the GitHub token of --token has invalid characters",
            ),
        ] {
            assert_eq!(parse(line, &[]).err().as_deref(), Some(error), "{line}");
        }
        let env = [("GITHUB_TOKEN", "one"), ("SPT_GITHUB_TOKEN", " two ")];
        for (line, env, expected) in [
            (
                "update --token three",
                &env[..],
                Some(("three", "--token", true)),
            ),
            ("update", &env, Some(("two", "SPT_GITHUB_TOKEN", false))),
            ("update", &env[..1], Some(("one", "GITHUB_TOKEN", false))),
            ("update", &[("GITHUB_TOKEN", "a b")], None),
            ("update", &[], None),
        ] {
            let it = parse(line, env).unwrap();
            let token = it.token.as_ref();
            let token = token.map(|token| (&*token.value, token.name, token.explicit));
            assert_eq!(token, expected);
            assert_eq!(it.timeout, Duration::from_secs(30));
        }
    }
}
