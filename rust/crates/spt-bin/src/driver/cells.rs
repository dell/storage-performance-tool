//! Operations on some parts of each object, those that change its data, reads
//! that compare it, and copies, which the storage makes. What an operation asks for and what it expects
//! depends on the state of its object, which its list and the operations
//! before it tell.
use super::{carrier::Carrier, retry::Asked, split::Sent, *};
use crate::artifacts::Note;
use spt_core::range::{Policy, Span};
use spt_data::{Change, DataInput, ItemError, Layers, State, Wanted};
use spt_driver_s3::pieces::{Pieces, Source, Task};
use std::fmt::Write as _;

const OUTSIDE: &str = "the object does not have all bytes of item.data.ranges.fixed";
const OVERLAP: &str = "item.data.ranges.fixed names some bytes of the object twice";
const FEW: &str = "the object has fewer cells than item.data.ranges.random";

/// One range of `item.data.ranges.fixed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fixed {
    /// From the first byte to the second one.
    Part(u64, u64),
    /// From this byte on.
    From(u64),
    /// So many bytes at the end.
    Last(u64),
    /// So many bytes after the end.
    Append(u64),
}

impl Fixed {
    /// As in v5, each number can have a unit, such as `4KB`.
    fn parse(text: &str) -> Result<Self, String> {
        let number = |text: &str| spt_core::size::parse_engine(text);
        let inner = |text: &str| number(text).filter(|n| *n > 0);
        let range = match (text.strip_prefix('-'), text.strip_suffix('-')) {
            (Some(rest), Some(_)) => rest.strip_suffix('-').and_then(inner).map(Self::Append),
            (Some(rest), None) => inner(rest).map(Self::Last),
            (None, Some(rest)) => number(rest).map(Self::From),
            (None, None) => text.split_once('-').and_then(|(first, last)| {
                let (first, last) = (number(first)?, number(last)?);
                (first <= last).then_some(Self::Part(first, last))
            }),
        };
        range.ok_or_else(|| {
            format!(
                "item.data.ranges.fixed needs ranges such as 0-99, 100-, -100 or -100-, not {text:?}"
            )
        })
    }
}

/// Which bytes of each object.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Cover {
    Whole,
    /// So many of its cells.
    Random(u32),
    Fixed(Box<[Fixed]>),
}

impl Cover {
    /// As in v5, fixed ranges win.
    fn parse(ranges: &Value) -> Result<Self, String> {
        const LIST: &str = "item.data.ranges.fixed needs a list of texts";
        let fixed: Vec<&str> = match &ranges["fixed"] {
            Value::Null => Vec::new(),
            Value::String(text) => text.split(',').map(str::trim).collect(),
            Value::Array(all) => {
                let all = all.iter().map(|one| Some(one.as_str()?.trim()));
                all.collect::<Option<_>>().ok_or(LIST)?
            }
            _ => return Err(LIST.into()),
        };
        let fixed = fixed.into_iter().filter(|text| !text.is_empty());
        let fixed: Box<[_]> = fixed.map(Fixed::parse).collect::<Result<_, _>>()?;
        if !fixed.is_empty() {
            return Ok(Self::Fixed(fixed));
        }
        let random = &ranges["random"];
        let n = match random {
            Value::Null => Some(0),
            Value::String(text) => text.parse().ok(),
            _ => random.as_u64(),
        };
        // An object cannot have more cells than bits in its size.
        let n = n.ok_or("item.data.ranges.random requires a non-negative integer")?;
        let n = u32::try_from(n).unwrap_or(u32::MAX);
        Ok(if n == 0 { Self::Whole } else { Self::Random(n) })
    }
}

/// The settings `item.data.ranges` and `item.data.verify` of a load.
pub(crate) struct Settings {
    cover: Cover,
    /// Compare what reads get.
    verify: bool,
    /// Each new object is a copy of another one.
    copies: bool,
    /// The content of the objects, if that matters.
    data: Option<DataInput>,
    /// No data moves at all.
    mock: bool,
}

impl Settings {
    /// None for a load that neither reads parts of objects nor compares or
    /// changes their data. Apply the rules of v5, which ignores these settings
    /// for other kinds of operations.
    pub fn parse(v: &Value, op: OpType, kind: StepKind) -> Result<Option<Self>, String> {
        let cover = Cover::parse(&v["item"]["data"]["ranges"])?;
        let asked = v["item"]["data"]["verify"] == true;
        let ranged = cover != Cover::Whole;
        if kind == StepKind::Mixed {
            return match ranged || asked {
                true => Err(
                    "item.data.ranges and item.data.verify are not supported for mixed steps"
                        .into(),
                ),
                false => Ok(None),
            };
        }
        if copies(v, op) {
            return Self::copying(v).map(Some);
        }
        let (reads, tags) = (op == OpType::Read, special::has_tags(v));
        let updates = op == OpType::Update && (ranged || !tags);
        if !(updates || reads && (ranged || asked)) {
            return Ok(None);
        }
        let appends = matches!(&cover, Cover::Fixed(all) if all.iter().any(|r| matches!(r, Fixed::Append(_))));
        let sdk = spt_core::uses_sdk(v);
        let what = match (ranged, updates) {
            (true, _) => "item.data.ranges",
            (false, true) => "load.op.type=update",
            (false, false) => "item.data.verify=true",
        };
        let refusal = if reads && appends {
            "can only append to an object with load.op.type=update"
        } else if tags || updates && sdk && v["storage"]["object"]["tagging"]["enabled"] == true {
            // That driver would replace the data, and has no request for tags alone.
            "needs storage.object.tagging.enabled=false"
        } else if spt_core::in_metadata_mode(v) {
            "needs storage.integrity.mode=none"
        } else if reads && spt_core::uses_s3(v) && spt_core::reads_metadata_only(v) {
            "needs the content of objects and storage.net.http.read.metadata.only=false"
        } else if reads && Policy::from_config(v)?.is_some() {
            "cannot be combined with load.op.read.range"
        } else if ranged && sdk {
            "is not supported by the s3-aws storage driver"
        } else if reads && asked && (sdk || spt_core::uses_rdma(v)) {
            return Err(
                "item.data.verify=true needs storage.driver.type=s3, fs or dummy-mock".into(),
            );
        } else {
            let data = DataInput::parse(v)?;
            let mock = v["storage"]["driver"]["type"] == "dummy-mock";
            let verify = reads && compares(v) && !mock;
            return Ok((updates || ranged || verify).then(|| Self {
                cover,
                verify,
                copies: false,
                data: ((updates || verify) && !mock).then_some(data),
                mock,
            }));
        };
        Err(format!("{what} {refusal}"))
    }

    /// For a load that makes copies.
    fn copying(v: &Value) -> Result<Self, String> {
        let storage = &v["storage"];
        let recycle = &v["load"]["op"]["recycle"];
        let needed = if storage["object"]["tagging"]["enabled"] == true {
            "storage.object.tagging.enabled=false"
        } else if storage["checksum"]["enabled"] == true {
            // SPT does not have the data.
            "storage.checksum.enabled=false"
        } else if spt_core::in_metadata_mode(v) {
            "storage.integrity.mode=none"
        } else if recycle["mode"] == true && recycle["content"]["update"] == true {
            "load.op.recycle.content.update=false"
        } else {
            return Ok(Self {
                cover: Cover::Whole,
                verify: false,
                copies: true,
                data: None,
                mock: storage["driver"]["type"] == "dummy-mock",
            });
        };
        Err(format!(
            "item.input.path makes the new objects copies, which needs {needed}"
        ))
    }

    pub fn needs_data(&self) -> bool {
        self.data.is_some()
    }

    pub fn open(self) -> Result<Cells, ItemError> {
        let Self {
            cover,
            verify,
            copies,
            data,
            mock,
        } = self;
        let layers = data.map(|data| data.layers()).transpose()?;
        Ok(Cells {
            cover,
            verify,
            copies,
            layers,
            mock,
            sent: Sent::default(),
        })
    }
}

/// Whether the storage makes the new objects of such a load as copies of others,
/// as in v5.
pub(crate) fn copies(v: &Value, op: OpType) -> bool {
    let path = v["item"]["input"]["path"].as_str();
    op == OpType::Create && path.is_some_and(|path| !path.is_empty())
}

/// Whether the operations of a load are about parts of their objects.
pub(crate) fn is_ranged(v: &Value) -> Result<bool, String> {
    Ok(Cover::parse(&v["item"]["data"]["ranges"])? != Cover::Whole)
}

/// Whether the reads of a load have to be what their objects should be.
pub(crate) fn compares(v: &Value) -> bool {
    let data = &v["item"]["data"];
    data["verify"] == true && data["dedupable"] != false
}

/// What a user should know about such a load.
pub(crate) fn note(v: &Value, op: OpType) -> Option<Note> {
    let data = &v["item"]["data"];
    if op != OpType::Read || data["verify"] != true {
        return None;
    }
    if data["dedupable"] == false {
        // As in v5.
        let text = "item.data.verify=true is incompatible with item.data.dedupable=false; disabling verification";
        return Some(("WARN", text.into()));
    }
    let mock = v["storage"]["driver"]["type"] == "dummy-mock";
    mock.then(|| {
        let text =
            "The dummy-mock storage driver moves no data that item.data.verify=true could compare";
        ("WARN", text.into())
    })
}

/// Whether the objects of a load get new content each time that they come
/// again. Apply the rules of v5, where only a PUT of a whole object shows that.
pub(crate) fn renews(v: &Value, op: OpType, kind: StepKind) -> Result<bool, String> {
    let recycle = &v["load"]["op"]["recycle"];
    if recycle["content"]["update"] != true || recycle["mode"] != true {
        return Ok(false);
    }
    let whole = || Ok::<_, String>(Cover::parse(&v["item"]["data"]["ranges"])? == Cover::Whole);
    let puts = match op {
        OpType::Create => true,
        OpType::Update => !special::has_tags(v) && whole()?,
        _ => false,
    };
    let refusal = if !puts || kind == StepKind::Mixed {
        "only changes what a load creates or replaces as a whole"
    } else if kind.several() {
        "needs a step with a single load"
    } else if spt_core::in_metadata_mode(v) {
        "needs storage.integrity.mode=none"
    } else if split::are_asked(v, op)? {
        "writes whole objects and needs item.data.ranges.threshold=0"
    } else {
        return Ok(true);
    };
    Err(format!("load.op.recycle.content.update=true {refusal}"))
}

/// The same for the lanes of a load.
pub(crate) struct Cells {
    cover: Cover,
    verify: bool,
    pub copies: bool,
    /// None if nobody needs their bytes.
    pub layers: Option<Layers>,
    mock: bool,
    /// An operation without a proper range has no request.
    pub sent: Sent,
}

/// What an operation does with its object.
pub(crate) struct Work {
    /// Of the object, after an update.
    pub state: State,
    pub stamp: Option<u64>,
    /// In the order of the request.
    pub spans: Vec<Span>,
    /// Compare what comes.
    pub verify: bool,
    /// Then nothing may come after this, if the operation goes to the end.
    pub end: Option<u64>,
    pub ranged: bool,
    /// The file to copy.
    pub source: Option<String>,
}

impl Cells {
    /// Whether the operations are about parts of their objects.
    pub fn is_ranged(&self) -> bool {
        self.cover != Cover::Whole
    }

    /// Whether the last bytes of an object belong to what is read of it.
    fn goes_to_the_end(&self) -> bool {
        match &self.cover {
            Cover::Whole => true,
            Cover::Random(_) => false,
            Cover::Fixed(all) => all
                .iter()
                .any(|range| matches!(range, Fixed::From(_) | Fixed::Last(_))),
        }
    }

    /// Choose what an operation does with an object that has this `state`.
    /// `text` becomes what its Range header says after `bytes=`, and is empty
    /// for a whole object.
    fn choose(
        &self,
        state: &State,
        updates: bool,
        draw: impl FnMut(u64) -> u64,
        spans: &mut Vec<Span>,
        text: &mut String,
    ) -> Result<Option<Change>, &'static str> {
        spans.clear();
        text.clear();
        let size = state.size;
        match &self.cover {
            Cover::Whole => {
                spans.extend(Span::new(0, size));
                if let Some(last) = size.checked_sub(1).filter(|_| updates) {
                    let _ = write!(text, "0-{last}");
                }
            }
            Cover::Random(n) => {
                let change = match updates {
                    true => state.draw(*n, draw),
                    false => state.pick(*n, draw),
                };
                let change = change.ok_or(FEW)?;
                for (first, size) in state.ranges(&change) {
                    spans.extend(Span::new(first, size));
                    let comma = if text.is_empty() { "" } else { "," };
                    let _ = write!(text, "{comma}{first}-{}", first + size - 1);
                }
                return Ok(updates.then_some(change));
            }
            Cover::Fixed(all) => {
                let mut end = size;
                for (i, range) in all.iter().enumerate() {
                    let comma = if i == 0 { "" } else { "," };
                    let (first, size, own) = match *range {
                        Fixed::Part(first, last) => {
                            (first, last - first + 1, format!("{first}-{last}"))
                        }
                        Fixed::From(first) => {
                            (first, size.saturating_sub(first), format!("{first}-"))
                        }
                        Fixed::Last(n) => (size.checked_sub(n).ok_or(OUTSIDE)?, n, format!("-{n}")),
                        Fixed::Append(n) => {
                            // Each begins where those before it end. A server
                            // can only tell the length of the last one by itself.
                            let first = end;
                            let after = end.checked_add(n).ok_or(OUTSIDE)?;
                            let last = match i + 1 == all.len() {
                                true => String::new(),
                                false => (after - 1).to_string(),
                            };
                            (first, n, format!("{first}-{last}"))
                        }
                    };
                    let span = Span::new(first, size).ok_or(OUTSIDE)?;
                    // An update can make the object longer, but leaves no gap.
                    let fits = match range {
                        Fixed::Append(_) => true,
                        _ if updates => first <= end,
                        _ => span.last() < state.size,
                    };
                    if !fits {
                        return Err(OUTSIDE);
                    }
                    end = end.max(span.last() + 1);
                    spans.push(span);
                    let _ = write!(text, "{comma}{own}");
                }
            }
        }
        let end = spans.iter().map(|span| span.last() + 1).max();
        Ok(updates.then(|| state.overwrite(end.unwrap_or_default())))
    }
}

/// Sort the ranges, unless two of them have a byte in common.
fn sorted(spans: &[Span], sorted: &mut Vec<Span>) -> Result<(), &'static str> {
    sorted.clear();
    sorted.extend_from_slice(spans);
    sorted.sort_unstable_by_key(|span| span.first());
    let apart = sorted
        .windows(2)
        .all(|pair| pair[0].last() < pair[1].first());
    if apart { Ok(()) } else { Err(OVERLAP) }
}

/// The operation that a lane has begun.
struct Turn {
    index: u64,
    row: u64,
    /// Before the operation.
    state: State,
    change: Option<Change>,
    /// Why nothing can be requested, or what became of the connection if the
    /// lane has asked for one already.
    opened: Result<Option<Result<(), RequestError>>, RequestError>,
}

pub(crate) struct Lane<C> {
    carrier: C,
    plan: Arc<Plan>,
    rng: fastrand::Rng,
    /// What the last operation drew its cells from, if the load tries operations
    /// again. Such an attempt needs the same ones, as the storage may have what
    /// was sent before.
    drew: Option<fastrand::Rng>,
    asked: Asked,
    path: String,
    version: String,
    /// What the object becomes a copy of, and its version.
    source: [String; 2],
    turn: Option<Turn>,
    spans: Vec<Span>,
    sorted: Vec<Span>,
    range: String,
    stamp: Option<u64>,
    /// What an update sends, or a buffer for files.
    body: Vec<u8>,
}

impl<C: Carrier> Lane<C> {
    /// Find out what the operation with this `index` has to do.
    async fn begin(&mut self, index: u64) -> Result<(), Failure> {
        let plan = self.plan.clone();
        let cells = plan.cells.as_ref().expect("a load with cells");
        let index = plan.turn(index).await;
        let row = plan.row(index);
        let (path, version) = (&mut self.path, &mut self.version);
        version.clear();
        let updates = plan.op == OpType::Update;
        let located = if plan.files.is_some() {
            plan.items.local_path(row, path)
        } else if plan.versions && !cells.copies {
            plan.items.versioned_path(row, path, version)
        } else {
            // A copy is a new version, whatever the one before it has.
            plan.items.path(row, path)
        };
        let size = located.map_err(Failure::Fatal)?;
        if plan.versions && plan.retry.is_some() {
            self.asked.settle(version);
        }
        if cells.copies {
            let [source, version] = &mut self.source;
            let found = plan
                .items
                .source(row, plan.files.is_some(), source, version);
            found.map_err(Failure::Fatal)?;
            // An older version can become the latest one again.
            let same = plan.files.is_none() && version.is_empty() && *source == self.path;
            self.spans.clear();
            self.spans.extend(Span::new(0, size as u64));
            self.turn = Some(Turn {
                index,
                row,
                state: State::new(0, size as u64, 0),
                change: None,
                opened: match same {
                    true => Err(RequestError::OntoItself),
                    false => Ok(None),
                },
            });
            return Ok(());
        }
        if updates && !cells.mock {
            // The object gets a new one.
            version.clear();
        }
        let layers = cells.layers.as_ref();
        let stamped = layers.is_some_and(|layers| !layers.is_dedupable());
        let found = plan.items.state(row, path, stamped);
        let (state, stamp) = found.map_err(Failure::Fatal)?;
        self.stamp = stamp;
        if plan.retry.is_some() {
            match &self.drew {
                Some(rng) if self.asked.again => self.rng = rng.clone(),
                _ => self.drew = Some(self.rng.clone()),
            }
        }
        let draw = |below| self.rng.u64(..below);
        let (spans, range) = (&mut self.spans, &mut self.range);
        let chosen = cells
            .choose(&state, updates, draw, spans, range)
            .and_then(|change| {
                sorted(&self.spans, &mut self.sorted)?;
                Ok(change)
            });
        let (change, opened) = match chosen {
            Ok(change) => (change, Ok(None)),
            Err(reason) => (None, Err(RequestError::NoRange(reason))),
        };
        if let (Some(change), Some(layers), None) = (&change, layers, &plan.files) {
            self.body.clear();
            let state = state.after(change);
            for span in &self.spans {
                let wanted = Wanted {
                    state: &state,
                    stamp,
                    first: span.first(),
                    from: span.first(),
                    size: span.length(),
                };
                let filled = layers.fill(wanted, &mut self.body);
                filled.map_err(|reason| Failure::Fatal(reason.into()))?;
            }
        }
        self.turn = Some(Turn {
            index,
            row,
            state,
            change,
            opened,
        });
        Ok(())
    }

    /// Request the parts. `opened` tells about the connection, if there is one.
    async fn request(
        &mut self,
        state: &State,
        updates: bool,
        opened: Option<Result<(), RequestError>>,
    ) -> Result<u64, RequestError> {
        let opened = match opened {
            Some(opened) => opened,
            None => self.open().await,
        };
        if let Err(reason) = opened {
            self.unsent(reason);
            return Err(reason);
        }
        let plan = self.plan.clone();
        let cells = plan.cells.as_ref().expect("a load with cells");
        let layers = cells.layers.as_ref().filter(|_| cells.verify);
        let mut differs = |at, bytes: &[u8]| layers.and_then(|l| l.differs(state, at, bytes));
        let task = if cells.copies {
            let [path, version] = &self.source;
            Task::Copy(Source {
                path,
                version,
                size: state.size,
            })
        } else if updates {
            Task::Write(&self.body)
        } else {
            Task::Read(&self.sorted, layers.is_some().then_some(&mut differs))
        };
        let pieces = Pieces {
            range: Some(&*self.range).filter(|range| !range.is_empty()),
            task,
        };
        let version = &mut self.version;
        let sent = self.carrier.pieces(&self.path, version, pieces).await;
        cells.sent.count(sent.is_ok(), true);
        sent
    }

    /// The operation ends here.
    #[cold]
    fn unsent(&mut self, reason: RequestError) {
        let op = self.plan.op;
        if let Some(client) = self.carrier.requester() {
            client.unsent(op, &self.path, &self.version, reason);
        } else if self.plan.files.is_some() {
            let traces = &self.plan.traces;
            traces.local(op, &self.path, Instant::now(), None);
        }
    }

    async fn open(&mut self) -> Result<(), RequestError> {
        let opened = self.carrier.open().await;
        if opened.is_err()
            && let Some(cells) = &self.plan.cells
        {
            cells.sent.count(false, false);
        }
        opened
    }
}

impl<C: Carrier> by_bucket::Located for Lane<C> {
    fn path(&self) -> &str {
        &self.path
    }
}

impl<C: Carrier> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;

    fn ready(&mut self) -> bool {
        self.plan.goes_on()
    }

    fn try_acquire(&mut self) -> bool {
        self.carrier.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.begin(index).await?;
        let proper = self.turn.as_ref().is_some_and(|turn| turn.opened.is_ok());
        if !proper {
            self.carrier.leave();
            return Ok(());
        }
        let now = self.open().await;
        if let Some(turn) = &mut self.turn {
            turn.opened = Ok(Some(now));
        }
        Ok(())
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        if self.turn.is_none() {
            self.begin(index).await?;
        }
        let turn = self.turn.take().expect("it has just begun");
        let Turn {
            index,
            row,
            state,
            change,
            opened,
        } = turn;
        let plan = self.plan.clone();
        let unfinished = Unfinished(&plan, index, row);
        let updates = plan.op == OpType::Update;
        let cells = plan.cells.as_ref().expect("a load with cells");
        let opened = opened.map_err(|reason| {
            self.unsent(reason);
            plan.refuse(reason)
        })?;
        let sample = if let Some(files) = &plan.files {
            let work = Work {
                state: change.map_or(state, |change| state.after(&change)),
                stamp: self.stamp,
                spans: std::mem::take(&mut self.spans),
                verify: cells.verify,
                end: (cells.verify && cells.goes_to_the_end()).then_some(state.size),
                ranged: cells.is_ranged(),
                source: cells.copies.then(|| std::mem::take(&mut self.source[0])),
            };
            let (path, buffer) = (&mut self.path, &mut self.body);
            let sample = files::work(&plan, files, work, path, buffer).await?;
            if !updates && !cells.is_ranged() {
                plan.items.set_size(index, row, sample.bytes as usize);
            }
            sample
        } else if cells.mock {
            if plan.versions {
                // A list still has it.
                versions::add(&mut self.path, &self.version);
            }
            Sample {
                bytes: self.spans.iter().map(|span| span.length()).sum(),
                latency_us: 0,
                first_byte_us: None,
            }
        } else {
            let sent = self.request(&state, updates, opened).await;
            let bytes = sent.map_err(|reason| plan.refuse(reason))?;
            plan.keep_version(index, row, &mut self.path, &self.version);
            let [latency_us, first_byte_us] = self.carrier.times();
            Sample {
                bytes,
                latency_us,
                first_byte_us: Some(first_byte_us),
            }
        };
        let state = match &change {
            Some(change) => plan.items.change(row, state, |state| state.after(change)),
            None => state,
        };
        if let Some(output) = &plan.output {
            if cells.copies {
                // It has all that the list says about its source.
                plan.keep(output, index, row, &self.path, state.size as usize)?;
            } else {
                plan.keep_state(output, index, row, &self.path, &state)?;
            }
        }
        std::mem::forget(unfinished);
        Ok(sample)
    }
}

impl<C: Carrier> super::retry::Repeating for Lane<C> {
    fn leave(&mut self) {
        self.turn = None;
        self.carrier.leave();
    }

    fn attempt(&mut self, tries: u32) {
        self.asked.attempt(tries);
    }
}

/// A load with such operations, on any route.
pub(crate) struct Parted<W>(pub Arc<W>, pub Arc<Plan>);

impl<W: Workload<Client: Carrier>> Workload for Parted<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            carrier: self.0.connect(shard, lane)?,
            plan: self.1.clone(),
            rng: fastrand::Rng::new(),
            drew: None,
            asked: Asked::default(),
            path: String::with_capacity(128),
            version: String::new(),
            source: Default::default(),
            turn: None,
            spans: Vec::new(),
            sorted: Vec::new(),
            range: String::new(),
            stamp: None,
            body: Vec::new(),
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.0.record(shard, duration, result);
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        self.0.byte_progress()
    }
    fn gives_up(&self) -> bool {
        self.0.gives_up()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.0.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.0.close_window(stop, in_flight);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cells(ranges: Value) -> Result<Cells, String> {
        Ok(Cells {
            cover: Cover::parse(&ranges)?,
            verify: false,
            copies: false,
            layers: None,
            mock: false,
            sent: Sent::default(),
        })
    }

    /// The Range header, or why there is none, and the state after an update.
    fn asked(ranges: Value, state: &State, updates: bool) -> Result<(String, State), &'static str> {
        let (mut spans, mut text) = (Vec::new(), String::new());
        let chosen = cells(ranges)
            .unwrap()
            .choose(state, updates, |_| 0, &mut spans, &mut text)?;
        sorted(&spans, &mut Vec::new())?;
        let after = chosen.map_or(*state, |change| state.after(&change));
        Ok((text, after))
    }

    #[test]
    fn ranges_are_as_in_v5() {
        let object = State::new(7, 1000, 0);
        let larger = |size| State::new(7, size, 0);
        for (fixed, updates, text, after) in [
            (json!(["0-99"]), false, "0-99", object),
            (json!("1KB-2KB, 5-5"), true, "", object),
            (json!(["-10", "0-0"]), true, "-10,0-0", object),
            (json!("990-,5-6"), false, "990-,5-6", object),
            (json!(["-5-"]), true, "1000-", larger(1005)),
            (json!(["-5-", "-6-"]), true, "1000-1004,1005-", larger(1011)),
            (json!(["990-1009"]), true, "990-1009", larger(1010)),
            (json!(["1000-1009"]), true, "1000-1009", larger(1010)),
        ] {
            let got = asked(json!({"fixed": fixed, "random": 3}), &object, updates);
            match text {
                "" => assert_eq!(got, Err(OUTSIDE), "{fixed}"),
                _ => assert_eq!(got, Ok((text.to_owned(), after)), "{fixed}"),
            }
        }
        for (fixed, updates, reason) in [
            ("1001-1002", true, OUTSIDE),
            ("999-1000", false, OUTSIDE),
            ("1000-", false, OUTSIDE),
            ("-1001", true, OUTSIDE),
            ("0-10,10-11", false, OVERLAP),
            ("995-,-1", true, OVERLAP),
            ("-5-,1000-1001", true, OVERLAP),
        ] {
            let got = asked(json!({"fixed": fixed}), &object, updates);
            assert_eq!(got, Err(reason), "{fixed}");
        }
        for wrong in [
            "", "-", "--", "5", "a-b", "9-1", "-0", "-0-", "1-2-3", "5--",
        ] {
            assert!(Fixed::parse(wrong).is_err(), "{wrong}");
        }
        for wrong in [
            json!({"fixed": 5}),
            json!({"fixed": [5]}),
            json!({"random": -1}),
        ] {
            assert!(Cover::parse(&wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn cells_are_as_in_v5() {
        // Cells of 1, 2, 4, 8 and 5 bytes.
        let object = State::new(7, 20, 0);
        let all = asked(json!({"random": 5}), &object, true).unwrap();
        assert_eq!(all.0, "0-0,1-2,3-6,7-14,15-19");
        let (text, two) = asked(json!({"random": "2"}), &object, true).unwrap();
        assert_eq!((&*text, two.to_string()), ("0-0,1-2", "7,20,0/03".into()));
        // What is left of this layer comes first, then cells of the next one.
        let (text, next) = asked(json!({"random": 4}), &two, true).unwrap();
        assert_eq!(
            (&*text, next.to_string()),
            ("3-6,7-14,15-19,0-0", "7,20,1/01".into())
        );
        let (text, same) = asked(json!({"random": 4}), &two, false).unwrap();
        assert_eq!((&*text, same), ("0-0,1-2,3-6,7-14", two));
        for (random, size) in [(6, 20), (1, 0), (u64::MAX, 20)] {
            let got = asked(json!({"random": random}), &State::new(7, size, 0), true);
            assert_eq!(got, Err(FEW));
        }
        // A list can have such objects. Nothing of them has a range.
        for (size, text) in [(0, ""), (1, "0-0"), (20, "0-19")] {
            let object = State::new(7, size, 3);
            let got = asked(json!({"random": 0, "fixed": []}), &object, true);
            assert_eq!(got, Ok((text.to_owned(), object)));
        }
    }
}
