use clap::{Parser, Subcommand};
use spt_build_info::EngineBuildInfo;
use std::io::{self, Write};

#[derive(Parser)]
#[command(
    name = "spt",
    about = "Storage Performance Tool (native preview)",
    disable_version_flag = true,
    arg_required_else_help = true,
    args_conflicts_with_subcommands = true
)]
struct Cli {
    /// Print build metadata.
    #[arg(short = 'v', long)]
    version: bool,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Print build metadata.
    Version {
        /// Print the native Engine Build Record as JSON.
        #[arg(long)]
        json: bool,
    },
}

fn main() -> io::Result<()> {
    let cli = Cli::parse();
    // No workload drivers are linked into the preview binary yet.
    let build = EngineBuildInfo::current(Vec::new());
    let mut out = io::stdout().lock();
    if matches!(cli.command, Some(Command::Version { json: true })) {
        serde_json::to_writer(&mut out, &build)?;
        writeln!(out)
    } else {
        writeln!(
            out,
            "spt version: {}\ncommit: {}\nbuilt: {}",
            build.version, build.revision, build.build_time
        )
    }
}
