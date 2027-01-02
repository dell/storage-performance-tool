//! Programs that a trusted script starts as with `java.lang.ProcessBuilder`.
//! They run as the user of SPT, in its environment and without any input.
//! Each is the leader of a group of its own, which ends with the scenario.
use super::{Command as Given, Redirect, Secrets, diagnostic};
use crate::Budget;
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    io::Errno,
    process::{Pid, Signal, kill_process_group, test_kill_process, test_kill_process_group},
};
use std::{
    collections::VecDeque,
    fs::File,
    io::{self, BufRead, BufReader, PipeReader, Read},
    os::unix::{
        fs::{FileTypeExt, OpenOptionsExt},
        process::{CommandExt, ExitStatusExt},
    },
    path::Path,
    process::{Child, Command, Stdio},
    rc::Rc,
    sync::{Arc, Condvar, Mutex},
    thread,
    time::{Duration, Instant},
};

/// What a program can write before somebody reads it. It never has to wait
/// for that, unlike in Java.
const MAX_OUTPUT: usize = 1024 * 1024;
const POLL: Duration = Duration::from_millis(5);
/// How long a program has between the request to end and its end.
const GRACE: Duration = Duration::from_secs(2);
/// How long the last lines of a program may take to SPT's own output.
const LAST_LINES: Duration = Duration::from_millis(200);

#[derive(Default)]
struct Output {
    text: VecDeque<u8>,
    ended: bool,
    /// More than SPT keeps.
    lost: bool,
}

/// The output of a program that nobody has read yet.
#[derive(Default)]
struct Stream {
    output: Mutex<Output>,
    changed: Condvar,
}

impl Stream {
    fn change(&self, change: impl FnOnce(&mut Output)) {
        change(&mut self.output.lock().unwrap());
        self.changed.notify_all();
    }

    fn fill(&self, mut from: PipeReader) {
        let mut part = [0; 8192];
        while let Ok(n @ 1..) = from.read(&mut part) {
            self.change(|output| {
                output.lost |= output.text.len() + n > MAX_OUTPUT;
                if !output.lost {
                    output.text.extend(&part[..n]);
                }
            });
        }
        self.change(|output| output.ended = true);
    }

    /// Show each line, and keep nothing.
    fn show(&self, from: PipeReader, secrets: &Secrets) {
        let mut from = BufReader::new(from);
        let mut line = Vec::new();
        loop {
            line.clear();
            let mut part = from.by_ref().take(MAX_OUTPUT as u64);
            if !matches!(part.read_until(b'\n', &mut line), Ok(1..)) {
                break;
            }
            let text = String::from_utf8_lossy(&line);
            let text = text.trim_end_matches(['\n', '\r']);
            let _ = diagnostic(secrets.scrub(text.into(), usize::MAX) + "\n");
        }
        self.change(|output| output.ended = true);
    }

    fn line(&self, budget: &Budget) -> Result<Option<String>, String> {
        let mut output = self.output.lock().unwrap();
        loop {
            if output.lost {
                return Err("a program wrote over 1 MiB before the scenario read it. \
                            Redirect its output to a file"
                    .into());
            }
            let end = output.text.iter().position(|c| *c == b'\n');
            if end.is_some() || output.ended {
                let n = end.map_or(output.text.len(), |end| end + 1);
                let line: Vec<u8> = output.text.drain(..n).collect();
                let text = String::from_utf8_lossy(&line);
                let text = text.strip_suffix('\n').unwrap_or(&text);
                let text = text.strip_suffix('\r').unwrap_or(text);
                if n == 0 {
                    output.text = VecDeque::new();
                }
                return Ok((n > 0).then(|| text.to_owned()));
            }
            budget.idle()?;
            output = self.changed.wait_timeout(output, POLL).unwrap().0;
        }
    }

    fn settle(&self, until: Instant) {
        let mut output = self.output.lock().unwrap();
        while !output.ended {
            let Some(left) = until.checked_duration_since(Instant::now()) else {
                break;
            };
            output = self.changed.wait_timeout(output, left).unwrap().0;
        }
    }
}

struct Process {
    child: Child,
    code: Option<i32>,
    /// Nothing of it runs any more, so that another process can get its number.
    gone: bool,
    /// Its last lines are to be seen, or nobody waits for them any more.
    settled: bool,
    /// What the script can read of its output and its errors.
    read: [Option<Arc<Stream>>; 2],
    /// What goes to the output of SPT.
    shown: Vec<Arc<Stream>>,
}

impl Process {
    fn pid(&self) -> Pid {
        Pid::from_child(&self.child)
    }

    /// Its exit code, if it has ended.
    fn look(&mut self) -> Result<Option<i32>, String> {
        if self.code.is_none() {
            let status = self.child.try_wait();
            let status = status.map_err(|e| format!("cannot wait for a program: {e}"))?;
            self.code = status.map(|status| {
                let signal = status.signal().map(|signal| 128 + signal);
                status.code().or(signal).unwrap_or(-1)
            });
            self.runs();
        }
        Ok(self.code)
    }

    /// The same once its last lines are to be seen.
    fn code(&mut self) -> Result<Option<i32>, String> {
        let code = self.look()?;
        if code.is_some() && !std::mem::replace(&mut self.settled, true) {
            self.settle(Instant::now() + LAST_LINES);
        }
        Ok(code)
    }

    fn settle(&self, until: Instant) {
        self.shown.iter().for_each(|one| one.settle(until));
    }

    /// Whether it or something that it has left in the background still runs.
    /// Its number belongs to them for as long as they do, and no new process
    /// gets it. So one that has it after the end of this one is a stranger.
    fn runs(&mut self) -> bool {
        if self.code.is_some() && !self.gone {
            let gone = Err(Errno::SRCH);
            self.gone = test_kill_process_group(self.pid()) == gone
                || test_kill_process(self.pid()) != gone;
        }
        !self.gone
    }

    fn signal(&mut self, signal: Signal) {
        if self.runs() {
            // All of them can have ended by now.
            let _ = kill_process_group(self.pid(), signal);
        }
    }
}

/// Open the target of an output. A pipe needs somebody who reads it, and the
/// script waits for that as the program would.
fn open(budget: &Budget, path: &Path, append: bool) -> Result<File, String> {
    let mut options = File::options();
    options.create(true).append(append);
    options.write(true).truncate(!append);
    options.custom_flags(OFlags::NONBLOCK.bits() as i32);
    let failed = |e: io::Error| format!("cannot write {}: {e}", path.display());
    let file = loop {
        match options.open(path) {
            // A socket has the same error, and a terminal that there is not.
            Err(e)
                if e.raw_os_error() == Some(Errno::NXIO.raw_os_error())
                    && path.metadata().is_ok_and(|file| file.file_type().is_fifo()) =>
            {
                budget.idle()?;
                thread::sleep(POLL);
            }
            file => break file.map_err(failed)?,
        }
    };
    let flags = fcntl_getfl(&file).map_err(|e| failed(e.into()))?;
    fcntl_setfl(&file, flags - OFlags::NONBLOCK).map_err(|e| failed(e.into()))?;
    Ok(file)
}

/// The programs of a scenario, by their numbers.
#[derive(Default)]
pub(crate) struct Processes(Vec<Process>);

/// A program writes here, and somebody else can read it.
fn connect(read: impl FnOnce(PipeReader) + Send + 'static) -> io::Result<io::PipeWriter> {
    let (from, to) = io::pipe()?;
    let reader = thread::Builder::new().name("spt-program".into());
    reader.spawn(move || read(from))?;
    Ok(to)
}

impl Processes {
    pub(super) fn start(
        &mut self,
        budget: &Budget,
        given: &Given,
        secrets: &Rc<Secrets>,
    ) -> Result<usize, String> {
        // See what has ended, before others can get the number.
        for process in &mut self.0 {
            let _ = process.look();
            process.runs();
        }
        let (program, args) = given.argv.split_first().ok_or("a program has no name")?;
        let mut command = Command::new(program);
        command.args(args).stdin(Stdio::null()).process_group(0);
        if let Some(dir) = &given.cwd {
            command.current_dir(dir);
        }
        let mut read = [None, None];
        let mut shown = Vec::new();
        let failed = |e| format!("cannot run program {program:?}: {e}");
        let mut to = |target: &Option<Redirect>, place: usize| match target {
            None => {
                let stream = read[place].insert(Arc::<Stream>::default()).clone();
                let pipe = connect(move |from| stream.fill(from)).map_err(failed)?;
                pipe.try_clone()
                    .map(|second| (Stdio::from(pipe), Stdio::from(second)))
                    .map_err(failed)
            }
            Some(Redirect::Inherit) => {
                let stream = Arc::<Stream>::default();
                shown.push(stream.clone());
                let secrets = (**secrets).clone();
                let pipe = connect(move |from| stream.show(from, &secrets)).map_err(failed)?;
                pipe.try_clone()
                    .map(|second| (Stdio::from(pipe), Stdio::from(second)))
                    .map_err(failed)
            }
            Some(Redirect::To(path) | Redirect::AppendTo(path)) => {
                let append = matches!(target, Some(Redirect::AppendTo(_)));
                let file = open(budget, path, append)?;
                let second = file.try_clone().map_err(failed)?;
                Ok((Stdio::from(file), Stdio::from(second)))
            }
        };
        let (out, both) = to(&given.stdout, 0)?;
        let err = match given.merge {
            true => both,
            false => to(&given.stderr, 1)?.0,
        };
        command.stdout(out).stderr(err);
        let child = command.spawn().map_err(failed)?;
        self.0.push(Process {
            child,
            code: None,
            gone: false,
            settled: false,
            read,
            shown,
        });
        Ok(self.0.len() - 1)
    }

    fn get(&mut self, process: usize) -> Result<&mut Process, &'static str> {
        self.0.get_mut(process).ok_or("there is no such program")
    }

    /// The next line of its output, or of its errors. None at the end.
    pub(super) fn line(
        &mut self,
        budget: &Budget,
        process: usize,
        place: usize,
    ) -> Result<Option<String>, String> {
        match self.get(process)?.read.get(place) {
            Some(Some(stream)) => stream.line(budget),
            // It goes elsewhere.
            _ => Ok(None),
        }
    }

    /// Its exit code, if it ends within this time.
    pub(super) fn wait(
        &mut self,
        budget: &Budget,
        process: usize,
        most: Option<Duration>,
    ) -> Result<Option<i32>, String> {
        let until = most.and_then(|most| Instant::now().checked_add(most));
        loop {
            let code = self.get(process)?.code()?;
            if code.is_some() {
                return Ok(code);
            }
            budget.idle()?;
            let left = until.map(|until| until.saturating_duration_since(Instant::now()));
            if left.is_some_and(|left| left.is_zero()) {
                return Ok(None);
            }
            thread::sleep(left.map_or(POLL, |left| left.min(POLL)));
        }
    }

    pub(super) fn end(&mut self, process: usize, force: bool) -> Result<(), String> {
        let process = self.get(process)?;
        if process.code()?.is_none() {
            process.signal(if force { Signal::KILL } else { Signal::TERM });
        }
        Ok(())
    }

    /// The scenario is over, and so are its programs.
    pub(crate) fn end_all(&mut self) {
        let mut all = std::mem::take(&mut self.0);
        let mut running = |signal| {
            let mut n = 0;
            for process in &mut all {
                if matches!(process.look(), Ok(None)) {
                    n += 1;
                    if let Some(signal) = signal {
                        process.signal(signal);
                    }
                }
            }
            n > 0
        };
        let until = Instant::now() + GRACE;
        let mut open = running(Some(Signal::TERM));
        while open && Instant::now() < until {
            thread::sleep(POLL);
            open = running(None);
        }
        for process in &mut all {
            // Also what it has left in the background.
            process.signal(Signal::KILL);
            let _ = process.child.wait();
        }
        let until = Instant::now() + LAST_LINES;
        all.iter().for_each(|process| process.settle(until));
    }
}

impl Drop for Processes {
    fn drop(&mut self) {
        self.end_all();
    }
}
