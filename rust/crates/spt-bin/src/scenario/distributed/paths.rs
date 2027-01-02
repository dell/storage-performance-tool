//! Validate the worker-local contexts before assigning a controller ordinal.
use super::{Expected, custody::Counts};
use crate::driver::paths::{
    LARGEST, PORT, Planned, PlannedRdma,
    evidence::{HEADER, Requests, agree},
};
use csv::StringRecord;
use spt_core::OpType;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Write},
    net::Ipv4Addr,
    path::Path,
};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "inconsistent worker NIC paths";

/// Say that the evidence of the loads in `contexts` is missing.
pub(super) fn missing(
    path: &Path,
    run: i64,
    id: &str,
    index: usize,
    contexts: &str,
) -> io::Result<()> {
    let mut file = File::create_new(path)?;
    writeln!(file, "{HEADER}")?;
    let mut row = [""; 32];
    let run = run.to_string();
    let index = index.to_string();
    row[..6].copy_from_slice(&["2", &run, id, &index, "", "end"]);
    row[17..23].fill("0");
    row[23] = "false";
    row[24] = contexts;
    writeln!(file, "{}", row.join(","))
}

/// What a load did by the other evidence of its worker.
#[derive(Clone, Default)]
pub(super) struct Moved {
    pub counts: Counts,
    pub bytes: u64,
    /// The successful operations that had a payload.
    pub payloads: u64,
    pub requests: Option<Requests>,
}

/// The rows of a load, and then their sums.
struct Context<'a> {
    index: String,
    planned: &'a Planned,
    ops: &'a [OpType],
    moved: &'a Moved,
    totals: [u64; 6],
    routes: [u64; 2],
    sources: HashMap<String, Vec<String>>,
    destinations: HashMap<String, Ipv4Addr>,
    paths: HashSet<(String, String)>,
    nics: HashSet<String>,
    /// What each NIC attempted and moved over RDMA.
    used_by: HashMap<String, [u64; 2]>,
    /// Whether the NICs have a device.
    devices: HashSet<bool>,
}

fn add(sum: &mut u64, n: u64) -> Result<()> {
    *sum = sum.checked_add(n).ok_or(INVALID)?;
    Ok(())
}

impl<'a> Context<'a> {
    fn new(index: usize, planned: &'a Planned, ops: &'a [OpType], moved: &'a Moved) -> Self {
        Self {
            index: index.to_string(),
            planned,
            ops,
            moved,
            totals: [0; 6],
            routes: [0; 2],
            sources: HashMap::new(),
            destinations: HashMap::new(),
            paths: HashSet::new(),
            nics: HashSet::new(),
            used_by: HashMap::new(),
            devices: HashSet::new(),
        }
    }

    /// Check the next row. The result is whether it was the last one.
    fn row(&mut self, row: &StringRecord, values: [u64; 6]) -> Result<bool> {
        let rdma = self.planned.rdma.as_ref();
        let moved = transports(row, rdma, self.ops, self.moved.requests)?;
        let sum = values[1..5].iter().try_fold(0u64, |a, b| a.checked_add(*b));
        if row[4] != self.index
            || !row[23].is_empty()
            || sum != Some(values[0])
            || (&row[5] != "path" && values != [0; 6])
        {
            return Err(INVALID);
        }
        let nic = &row[6];
        let empty = |start| row.iter().take(17).skip(start).all(str::is_empty);
        let identity = row.iter().skip(7).take(7).map(str::to_owned);
        let identity = identity.collect::<Vec<_>>();
        let takes_buffers = self.takes_buffers();
        let used = self.used_by.entry(nic.to_owned()).or_default();
        match &row[5] {
            "path" if self.nics.is_empty() => {
                let endpoint = &row[14];
                let ip = row[15].parse::<Ipv4Addr>().map_err(|_| INVALID)?;
                let port = row[16].parse::<u16>().map_err(|_| INVALID)?;
                add(&mut used[0], values[0])?;
                add(&mut used[1], moved[0])?;
                if nic.is_empty()
                    || row[7].parse::<Ipv4Addr>().is_err()
                    || self.planned.endpoints.get(endpoint) != Some(&port)
                    || !self.paths.insert((nic.to_owned(), endpoint.to_owned()))
                    || self
                        .sources
                        .entry(nic.to_owned())
                        .or_insert_with(|| identity.clone())
                        != &identity
                    || self
                        .destinations
                        .insert(endpoint.to_owned(), ip)
                        .is_some_and(|prev| prev != ip)
                {
                    return Err(INVALID);
                }
            }
            "nic"
                if empty(14)
                    && self.sources.get(nic) == Some(&identity)
                    && self.nics.insert(nic.to_owned()) =>
            {
                if let Some(rdma) = rdma {
                    // Admission opens every device or none.
                    self.devices.insert(!row[8].is_empty());
                    if !takes_buffers {
                        used[0] = 0;
                    }
                    if self.devices.len() > 1 || !buffers(row, rdma, *used)? {
                        return Err(INVALID);
                    }
                }
            }
            "none"
                if empty(6)
                    && self.nics.len() == self.sources.len()
                    && self.destinations.len() == self.planned.endpoints.len() =>
            {
                self.finish()?;
                return Ok(true);
            }
            _ => return Err(INVALID),
        }
        for (sum, n) in self.totals.iter_mut().zip(values) {
            add(sum, n)?;
        }
        for (sum, n) in self.routes.iter_mut().zip(moved) {
            add(sum, n)?;
        }
        Ok(false)
    }

    /// Whether its requests can need a buffer for RDMA.
    fn takes_buffers(&self) -> bool {
        let data = |op: &OpType| matches!(op, OpType::Create | OpType::Read);
        self.ops.iter().any(data) && !self.moved.requests.is_some_and(Requests::need_http)
    }

    /// Compare the sums with the other evidence.
    fn finish(&self) -> Result<()> {
        let [_, succeeded, failed, interrupted, unresolved, bytes] = self.totals;
        let moved = self.moved;
        let sums = [succeeded, failed, interrupted, unresolved];
        let [rdma, http] = self.routes;
        if !agree(sums, &moved.counts.totals(), moved.requests)
            || bytes != moved.bytes
            || (self.planned.rdma.is_some() && rdma.checked_add(http) != Some(moved.payloads))
        {
            return Err(INVALID);
        }
        Ok(())
    }
}

/// Check what the NICs of a worker did, where `moved` is of each load.
pub(super) fn check(
    expected: &Expected<'_>,
    file: Option<File>,
    moved: &[Moved],
) -> Result<Option<Vec<u8>>> {
    let contexts = expected.loads.iter().zip(moved).enumerate();
    let mut contexts = contexts.filter_map(|(i, (load, moved))| {
        Some(Context::new(i, expected.paths(i)?, &load.ops, moved))
    });
    let mut context = contexts.next();
    if context.is_none() {
        return if file.is_none() {
            Ok(None)
        } else {
            Err(INVALID)
        };
    }
    let mut reader = csv::Reader::from_reader(file.ok_or("missing worker NIC paths")?);
    if reader
        .headers()
        .map_err(|_| INVALID)?
        .iter()
        .ne(HEADER.split(','))
    {
        return Err(INVALID);
    }
    let mut writer = csv::Writer::from_writer(Vec::new());
    writer
        .write_record(HEADER.split(','))
        .map_err(|_| INVALID)?;
    let run = expected.run.to_string();
    let worker = expected.index.to_string();
    let mut totals = [0u64; 6];
    let mut routes = None;
    let mut end = false;
    for row in reader.records() {
        let row = row.map_err(|_| INVALID)?;
        if end
            || row.len() != 32
            || &row[0] != "2"
            || row[1] != run
            || &row[2] != expected.id
            || &row[3] != "0"
            || !row[24].is_empty()
            || row.iter().any(|s| s.chars().any(char::is_control))
        {
            return Err(INVALID);
        }
        let mut values = [0u64; 6];
        for (n, cell) in values.iter_mut().zip(row.iter().skip(17)) {
            *n = cell.parse().map_err(|_| INVALID)?;
        }
        if let Some(load) = &mut context {
            if load.row(&row, values)? {
                for (sum, n) in totals.iter_mut().zip(load.totals) {
                    add(sum, n)?;
                }
                if load.planned.rdma.is_some() {
                    let sums = routes.get_or_insert([0u64; 2]);
                    for (sum, n) in sums.iter_mut().zip(load.routes) {
                        add(sum, n)?;
                    }
                }
                context = contexts.next();
            }
        } else {
            // The last row has the sums of all loads.
            let routes = routes.map_or([const { String::new() }; 2], |sums| {
                sums.map(|n| n.to_string())
            });
            if &row[5] != "end"
                || !row[4].is_empty()
                || row.iter().take(17).skip(6).any(|s| !s.is_empty())
                || values != totals
                || &row[23] != "true"
                || row[25] != routes[0]
                || row[26] != routes[1]
                || row.iter().skip(27).any(|s| !s.is_empty())
            {
                return Err(INVALID);
            }
            end = true;
        }
        writer
            .write_record(
                row.iter()
                    .enumerate()
                    .map(|(i, s)| if i == 3 { worker.as_str() } else { s }),
            )
            .map_err(|_| INVALID)?;
    }
    if !end {
        return Err(INVALID);
    }
    Ok(Some(writer.into_inner().map_err(|_| INVALID)?))
}

/// Payloads by transport. Plain S3 leaves every RDMA column empty.
fn transports(
    row: &StringRecord,
    rdma: Option<&PlannedRdma>,
    ops: &[OpType],
    requests: Option<Requests>,
) -> Result<[u64; 2]> {
    let empty = |cells: std::ops::Range<usize>| cells.into_iter().all(|i| row[i].is_empty());
    let number = |i: usize| row[i].parse::<u64>().map_err(|_| INVALID);
    let nic = matches!(&row[5], "path" | "nic");
    let Some(rdma) = rdma else {
        return if empty(8..11) && empty(25..32) {
            Ok([0; 2])
        } else {
            Err(INVALID)
        };
    };
    // Without a device every payload used HTTP.
    let device = nic && !row[8].is_empty();
    if device {
        if number(9)? != u64::from(PORT) || number(10)? > u64::from(u8::MAX) {
            return Err(INVALID);
        }
    } else if !empty(8..11) || (nic && rdma.device) {
        return Err(INVALID);
    }
    if &row[5] != "nic" && !empty(27..32) {
        return Err(INVALID);
    }
    let moved = [number(25)?, number(26)?];
    let sum = moved[0].checked_add(moved[1]).ok_or(INVALID)?;
    // Only data of objects is a payload, and a listing counts none. A mixed
    // step does not say what a path did.
    let done = number(18)?;
    let possible = match (ops, requests) {
        // Other updates have no data. Requests for ranges never use RDMA.
        ([OpType::Create | OpType::Read | OpType::Update], Some(requests))
            if requests.need_http() =>
        {
            moved == [0, done]
        }
        // Not every request about an object in parts has some.
        ([OpType::Create | OpType::Read], Some(Requests::Parts(_))) => sum <= done,
        ([OpType::Create | OpType::Read], _) => sum == done,
        ([_], _) => sum == 0,
        _ => sum <= done,
    };
    if !possible || (&row[5] == "path" && !device && moved[0] > 0) {
        return Err(INVALID);
    }
    // Smaller payloads never use RDMA. Without a fallback, a threshold of
    // zero leaves HTTP only for those that no buffer can hold. A stored
    // object can be smaller than its inventory says, a created one cannot.
    let least = moved[0].checked_mul(rdma.threshold);
    // Nor does a copy, which is always over HTTP, need a buffer.
    let copied = requests.is_some_and(Requests::need_http);
    let created = !copied && !ops.contains(&OpType::Read) && ops.contains(&OpType::Create);
    let oversize = if created && rdma.threshold == 0 && !rdma.fallback {
        moved[1].checked_mul(LARGEST + 1)
    } else {
        Some(0)
    };
    let least = least.zip(oversize).and_then(|(a, b)| a.checked_add(b));
    let bytes = number(22)?;
    // One buffer holds the largest RDMA payload. HTTP has no such limit,
    // and a DELETE or a listing counts no bytes.
    if least.is_none_or(|least| least > bytes)
        || (moved[1] == 0 && bytes > moved[0].saturating_mul(LARGEST))
    {
        return Err(INVALID);
    }
    Ok(moved)
}

/// Whether one NIC's pool counts can belong to its operations.
fn buffers(row: &StringRecord, rdma: &PlannedRdma, [attempts, moved]: [u64; 2]) -> Result<bool> {
    let mut counts = [0u64; 5];
    for (count, cell) in counts.iter_mut().zip(row.iter().skip(27)) {
        *count = cell.parse().map_err(|_| INVALID)?;
    }
    let [created, hits, exhausted, unpooled, prewarmed] = counts;
    if row[8].is_empty() || !rdma.reuse {
        return Ok(counts == [0; 5]);
    }
    // A transfer takes an idle buffer or registers one. It never works
    // outside the pool. No operation waits for or takes a second buffer.
    Ok(unpooled == 0
        && prewarmed <= created
        && (created > 0 || hits == 0)
        && exhausted <= attempts
        && hits
            .checked_add(created - prewarmed)
            .is_some_and(|taken| (moved..=attempts).contains(&taken)))
}

#[cfg(test)]
mod tests {
    use super::{super::Load, *};
    use crate::driver::split;
    use std::io::Seek;

    /// A load of which only the worker at `index` chooses its NICs.
    fn load(op: OpType, index: usize, planned: Planned) -> Load {
        let mut paths: Vec<_> = (0..index).map(|_| None).collect();
        paths.push(Some(planned));
        Load {
            id: "read".into(),
            op,
            ops: vec![op],
            concurrency: 1,
            output: None,
            repeats: false,
            once: false,
            leaves: false,
            endless: false,
            range: None,
            splits: false,
            cells: false,
            retries: false,
            names: Vec::new(),
            disabled: false,
            paths,
        }
    }

    fn file(data: &str) -> Option<File> {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(data.as_bytes()).unwrap();
        file.rewind().unwrap();
        Some(file)
    }

    #[test]
    fn reject_wrong_worker_incomplete_duplicate_or_unbalanced_paths() {
        let build = crate::build();
        let planned = Planned {
            endpoints: HashMap::from([("host".to_owned(), 9000)]),
            rdma: None,
        };
        let loads = [load(OpType::Read, 3, planned)];
        let expected = Expected {
            integrity: None,
            deletes: None,
            withheld: false,
            index: 3,
            run: 9,
            id: "read",
            loads: &loads,
            build: &build,
            idle: false,
        };
        let counts = Counts {
            selected: 4,
            accepted: 1,
            failed: 1,
            unattempted: 1,
            unresolved: 1,
            ..Default::default()
        };
        let moved = Moved {
            counts,
            bytes: 16,
            payloads: 1,
            requests: None,
        };
        let path =
            "2,9,read,0,0,path,lo,127.0.0.1,,,,,,1,host,127.0.0.1,9000,4,1,1,1,1,16,,,,,,,,,";
        let nic = "2,9,read,0,0,nic,lo,127.0.0.1,,,,,,1,,,,0,0,0,0,0,0,,,,,,,,,";
        let none = "2,9,read,0,0,none,,,,,,,,,,,,0,0,0,0,0,0,,,,,,,,,";
        let end = "2,9,read,0,,end,,,,,,,,,,,,4,1,1,1,1,16,true,,,,,,,,";
        let data = format!("{HEADER}\n{path}\n{nic}\n{none}\n{end}\n");
        let verify = |data: &str| check(&expected, file(data), std::slice::from_ref(&moved));
        let out = verify(&data).unwrap().unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            data.replace("read,0,", "read,3,")
        );
        for bad in [
            data.replace("read,0,", "read,4,"),
            data.replace("9000,4", "9000,5"),
            data.replace("9000,4", "9001,4"),
            data.replace(",true,", ",false,"),
            data.replace("16,true", "15,true"),
            data.replace(path, &format!("{path}\n{path}")),
            data.replace(nic, ""),
            data.replace(end, ""),
            data.replace(none, ""),
            data.replace("4,1,1,1,1", "4,1,2,0,1"),
        ] {
            assert!(verify(&bad).is_err(), "{bad}");
        }
        assert!(check(&expected, None, std::slice::from_ref(&moved)).is_err());
        assert!(verify(&data.replace("16,,,,,,,,,", "16,,,1,0,,,,,")).is_err());
        // An operation with several requests can have failed ones before its
        // success, and none at the end.
        for (attempts, values, fits) in [
            (3, "6,1,3,1,1,16", true),
            (3, "4,1,3,0,0,16", true),
            (3, "6,1,3,2,0,16", true),
            (3, "7,1,3,2,1,16", false),
            (3, "6,1,3,0,2,16", false),
            (2, "6,1,3,1,1,16", false),
        ] {
            let moved = Moved {
                requests: Some(Requests::Repeated(attempts)),
                ..moved.clone()
            };
            let data = data.replace("4,1,1,1,1,16", values);
            let result = check(&expected, file(&data), std::slice::from_ref(&moved));
            assert_eq!(result.is_ok(), fits, "{values}");
        }
        // Operations that fail without a request leave fewer failed ones.
        for (requests, values, fits) in [
            (1, "4,1,1,1,1,16", true),
            (0, "3,1,0,1,1,16", true),
            (0, "1,1,0,0,0,16", true),
            (0, "0,0,0,0,0,16", false),
            (1, "5,1,1,1,2,16", false),
            // The connection of one that has not begun can fail, too.
            (2, "4,1,2,0,1,16", true),
            (2, "5,1,2,1,1,16", false),
            (2, "4,1,2,1,0,16", false),
            (3, "4,1,3,0,0,16", false),
        ] {
            let moved = Moved {
                requests: Some(Requests::Single(requests)),
                ..moved.clone()
            };
            let data = data.replace("4,1,1,1,1,16", values);
            let result = check(&expected, file(&data), std::slice::from_ref(&moved));
            assert_eq!(result.is_ok(), fits, "{values}");
        }
        // Parts have their own numbers.
        for (values, fits) in [
            ("9,5,2,0,2,16", true),
            ("9,4,3,0,2,16", false),
            ("9,5,2,0,2,15", false),
        ] {
            let moved = Moved {
                requests: Some(Requests::Parts(split::Requests {
                    succeeded: 5,
                    failed: 2,
                    payloads: 3,
                })),
                ..moved.clone()
            };
            let data = data.replace("4,1,1,1,1,16", values);
            let result = check(&expected, file(&data), std::slice::from_ref(&moved));
            assert_eq!(result.is_ok(), fits, "{values}");
        }
        // One that has no answer needs an object that is not complete. One that
        // never went out may belong to an object that has not started.
        for (accepted, failed, values, fits) in [
            (2, 0, "9,5,2,2,0,16", true),
            (2, 0, "9,5,2,0,2,16", false),
            (1, 1, "9,5,2,0,2,16", true),
        ] {
            let moved = Moved {
                counts: Counts {
                    selected: 2,
                    accepted,
                    failed,
                    ..Default::default()
                },
                bytes: 16,
                payloads: 3,
                requests: Some(Requests::Parts(split::Requests {
                    succeeded: 5,
                    failed: 2,
                    payloads: 3,
                })),
            };
            let data = data.replace("4,1,1,1,1,16", values);
            let result = check(&expected, file(&data), std::slice::from_ref(&moved));
            assert_eq!(result.is_ok(), fits, "{values}");
        }
    }

    #[test]
    fn rdma_columns_must_agree_with_the_payloads() {
        let build = crate::build();
        let planned = |fallback, device| Planned {
            endpoints: HashMap::from([("host".to_owned(), 9000)]),
            rdma: Some(PlannedRdma {
                threshold: 16,
                fallback,
                device,
                reuse: true,
            }),
        };
        let mut loads = [load(OpType::Read, 0, planned(false, true))];
        let counts = Counts {
            selected: 3,
            accepted: 3,
            ..Counts::default()
        };
        let data = format!(
            "{HEADER}\n\
            2,9,read,0,0,path,p1,10.0.0.1,mlx5_0,1,3,,,1,host,10.0.0.9,9000,3,3,0,0,0,48,,,2,1,,,,,\n\
            2,9,read,0,0,nic,p1,10.0.0.1,mlx5_0,1,3,,,1,,,,0,0,0,0,0,0,,,0,0,1,2,0,0,1\n\
            2,9,read,0,0,none,,,,,,,,,,,,0,0,0,0,0,0,,,0,0,,,,,\n\
            2,9,read,0,,end,,,,,,,,,,,,3,3,0,0,0,48,true,,2,1,,,,,\n"
        );
        let with = |data: &str, loads: &[Load], bytes, payloads, requests| {
            let expected = Expected {
                integrity: None,
                deletes: None,
                withheld: false,
                index: 0,
                run: 9,
                id: "read",
                loads,
                build: &build,
                idle: false,
            };
            let moved = Moved {
                counts: counts.clone(),
                bytes,
                payloads,
                requests,
            };
            check(&expected, file(data), &[moved])
        };
        let verify = |data: &str, loads: &[Load]| match &*loads[0].ops {
            [OpType::Create | OpType::Read] => with(data, loads, 48, 3, None),
            [_] => with(data, loads, 0, 0, None),
            _ => with(data, loads, 48, 2, None),
        };
        assert_eq!(
            verify(&data, &loads).unwrap().unwrap(),
            data.as_bytes(),
            "worker 0 keeps its ordinal"
        );
        let over_http = data
            .replace("mlx5_0,1,3", ",,")
            .replace("48,,,2,1", "48,,,0,3")
            .replace("true,,2,1", "true,,0,3")
            .replace("0,0,1,2,0,0,1", "0,0,0,0,0,0,0");
        for bad in [
            data.replace("48,,,2,1", "48,,,1,1"),
            data.replace("true,,2,1", "true,,1,2"),
            data.replace(",,2,1", ",,,"),
            data.replace("0,0,1,2,0,0,1", "0,0,,,,,"),
            data.replace("0,0,1,2,0,0,1", "1,0,1,2,0,0,1"),
            data.replace("mlx5_0,1,3", ",,"),
            data.replace("mlx5_0,1,3", "mlx5_0,,"),
            // Only port 1 and an 8-bit GID index can carry a DC target.
            data.replace("mlx5_0,1,3", "mlx5_0,2,3"),
            data.replace("mlx5_0,1,3", "mlx5_0,1,256"),
            // Pools that cannot have served two transfers.
            data.replace("0,0,1,2,0,0,1", "0,0,1,1,0,0,1"),
            data.replace("0,0,1,2,0,0,1", "0,0,1,2,0,0,2"),
            data.replace("0,0,1,2,0,0,1", "0,0,0,2,0,0,0"),
            data.replace("0,0,1,2,0,0,1", "0,0,1,2,0,1,1"),
            // Every payload over HTTP, without a device or a fallback.
            over_http.clone(),
            // More than three operations can take or wait for.
            data.replace("0,0,1,2,0,0,1", "0,0,1,4,0,0,1"),
            data.replace("0,0,1,2,0,0,1", "0,0,1,2,4,0,1"),
            // Two payloads of at least 16 bytes need more than 31.
            data.replace(",48,", ",31,"),
        ] {
            assert!(verify(&bad, &loads).is_err(), "{bad}");
        }
        // Three registered payloads hold at most 3 GiB.
        let full = |bytes: u64| {
            let data = data
                .replace(",48,", &format!(",{bytes},"))
                .replace(",,2,1,", ",,3,0,")
                .replace("0,0,1,2,0,0,1", "0,0,1,3,0,0,1");
            with(&data, &loads, bytes, 3, None)
        };
        assert!(full(3 << 30).is_ok());
        assert!(full((3 << 30) + 1).is_err());
        // One interface may continue without its device, and then has no pool.
        loads[0].paths = vec![Some(planned(true, false))];
        assert!(verify(&over_http, &loads).is_ok());
        let pooled = over_http.replace("0,0,0,0,0,0,0\n", "0,0,1,0,0,0,1\n");
        assert_ne!(pooled, over_http);
        assert!(verify(&pooled, &loads).is_err());
        loads[0].paths = vec![Some(planned(false, true))];
        // Ranges are never over RDMA, and take no buffer.
        let ranges = data
            .replace("48,,,2,1", "48,,,0,3")
            .replace("true,,2,1", "true,,0,3")
            .replace("0,0,1,2,0,0,1", "0,0,1,0,0,0,1");
        let taken = ranges.replace("0,0,1,0,0,0,1", "0,0,1,2,0,0,1");
        let waited = ranges.replace("0,0,1,0,0,0,1", "0,0,1,0,1,0,1");
        for (op, requests) in [
            (OpType::Read, Requests::Single(0)),
            (OpType::Update, Requests::Single(0)),
            (OpType::Read, Requests::Repeated(0)),
        ] {
            loads[0].ops = vec![op];
            let ranged = |data| with(data, &loads, 48, 3, Some(requests));
            assert!(ranged(&ranges).is_ok());
            for bad in [&data, &taken, &waited] {
                assert!(ranged(bad).is_err(), "{op:?} {bad}");
            }
        }
        // A listing moves no object, whatever its replies hold.
        for op in [OpType::Delete, OpType::List, OpType::Stat] {
            loads[0].ops = vec![op];
            assert!(verify(&data, &loads).is_err());
            let bodyless = data
                .replace("48,,,2,1", "0,,,0,0")
                .replace("48,true,,2,1", "0,true,,0,0")
                // It takes no buffer after the one registered in advance.
                .replace("0,0,1,2,0,0,1", "0,0,1,0,0,0,1");
            assert!(verify(&bodyless, &loads).is_ok());
            let taken = bodyless.replace("0,0,1,0,0,0,1", "0,0,1,2,0,0,1");
            assert!(verify(&taken, &loads).is_err());
        }
        // One of three mixed operations had no payload. Only the end knows
        // that, a path moves at most as many as it accepted.
        loads[0].ops = vec![OpType::Read, OpType::Stat];
        assert!(verify(&data, &loads).is_err());
        let mixed = |rdma: u64, http: u64| {
            data.replace("48,,,2,1", &format!("48,,,{rdma},{http}"))
                .replace("true,,2,1", &format!("true,,{rdma},{http}"))
        };
        assert!(verify(&mixed(1, 1), &loads).is_ok());
        assert!(verify(&mixed(2, 0), &loads).is_ok());
        for bad in [mixed(1, 0), mixed(2, 2), mixed(1, 3)] {
            assert!(verify(&bad, &loads).is_err(), "{bad}");
        }
    }

    #[test]
    fn each_load_has_rows_of_its_own() {
        let build = crate::build();
        let planned = || Planned {
            endpoints: HashMap::from([("host".to_owned(), 9000)]),
            rdma: None,
        };
        // The second load has nothing to do here, or chooses no NICs.
        let mut loads = [0; 3].map(|_| load(OpType::Read, 0, planned()));
        loads[1].paths = vec![None];
        let did = |accepted, bytes| Moved {
            counts: Counts {
                selected: accepted,
                accepted,
                ..Counts::default()
            },
            bytes,
            payloads: accepted,
            requests: None,
        };
        let moved = [did(2, 32), did(5, 80), did(1, 8)];
        let rows = |context: usize, n: u64, bytes: u64| {
            let nic = "lo,127.0.0.1,,,,,,1";
            let blank = ",".repeat(11);
            format!(
                "2,9,read,0,{context},path,{nic},host,127.0.0.1,9000,{n},{n},0,0,0,{bytes},,,,,,,,,\n\
                 2,9,read,0,{context},nic,{nic},,,,0,0,0,0,0,0,,,,,,,,,\n\
                 2,9,read,0,{context},none{blank},0,0,0,0,0,0,,,,,,,,,\n"
            )
        };
        let end = |n: u64, bytes: u64| {
            let blank = ",".repeat(11);
            format!("2,9,read,0,,end{blank},{n},{n},0,0,0,{bytes},true,,,,,,,,\n")
        };
        let verify = |parts: &[String]| {
            let expected = Expected {
                integrity: None,
                deletes: None,
                withheld: false,
                index: 0,
                run: 9,
                id: "read",
                loads: &loads,
                build: &build,
                idle: false,
            };
            let data = format!("{HEADER}\n{}", parts.concat());
            check(&expected, file(&data), &moved).map(|out| out == Some(data.into_bytes()))
        };
        let (first, third) = (rows(0, 2, 32), rows(2, 1, 8));
        assert_eq!(
            verify(&[first.clone(), third.clone(), end(3, 40)]),
            Ok(true)
        );
        for bad in [
            vec![third.clone(), first.clone(), end(3, 40)],
            vec![first.clone(), end(2, 32)],
            vec![first.clone(), rows(1, 1, 8), end(3, 40)],
            vec![first.clone(), rows(1, 5, 80), third.clone(), end(8, 120)],
            // The sums are right, but not those of each load.
            vec![rows(0, 1, 8), rows(2, 2, 32), end(3, 40)],
            vec![first.clone(), third.clone(), end(4, 40)],
            vec![first, third, rows(3, 0, 0), end(3, 40)],
        ] {
            assert_eq!(verify(&bad), Err(INVALID), "{bad:?}");
        }
    }
}
