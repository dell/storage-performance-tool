//! Validate the worker-local context before assigning a controller ordinal.
use super::{Counts, Expected};
use crate::driver::paths::{LARGEST, PORT, PlannedRdma, evidence::HEADER};
use spt_core::OpType;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Write},
    net::Ipv4Addr,
    path::Path,
};

const INVALID: &str = "inconsistent worker NIC paths";

pub(super) fn missing(path: &Path, run: i64, id: &str, index: usize) -> io::Result<()> {
    let mut file = File::create_new(path)?;
    writeln!(file, "{HEADER}")?;
    let mut row = [""; 32];
    let run = run.to_string();
    let index = index.to_string();
    row[..6].copy_from_slice(&["2", &run, id, &index, "", "end"]);
    row[17..23].fill("0");
    row[23] = "false";
    row[24] = "0";
    writeln!(file, "{}", row.join(","))
}

pub(super) fn check(
    expected: &Expected<'_>,
    file: Option<File>,
    counts: &Counts,
    [bytes, payloads]: [u64; 2],
) -> Result<Option<Vec<u8>>, &'static str> {
    let Some(planned) = expected.paths else {
        return if file.is_none() {
            Ok(None)
        } else {
            Err(INVALID)
        };
    };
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
    let endpoints = &planned.endpoints;
    let mut totals = [0u64; 6];
    let mut routes = [0u64; 2];
    let mut sources = HashMap::new();
    let mut destinations = HashMap::new();
    let mut paths = HashSet::new();
    let mut nics = HashSet::new();
    // What each NIC attempted and moved over RDMA, and whether it has a device.
    let mut used_by = HashMap::<String, [u64; 2]>::new();
    let mut devices = HashSet::new();
    let mut none = false;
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
        let moved = transports(&row, planned.rdma.as_ref(), expected.ops)?;
        let used = used_by.entry(row[6].to_owned()).or_default();
        match (&row[5], &planned.rdma) {
            ("path", Some(_)) => {
                for (sum, n) in used.iter_mut().zip([values[0], moved[0]]) {
                    *sum = sum.checked_add(n).ok_or(INVALID)?;
                }
            }
            ("nic", Some(rdma)) => {
                // Admission opens every device or none.
                devices.insert(!row[8].is_empty());
                if devices.len() > 1 || !buffers(&row, rdma, *used)? {
                    return Err(INVALID);
                }
            }
            _ => {}
        }
        if &row[5] == "end" {
            if !none
                || !row[4].is_empty()
                || row.iter().take(17).skip(6).any(|s| !s.is_empty())
                || values != totals
                || moved != routes
                || (planned.rdma.is_some() && moved[0] + moved[1] != payloads)
                || &row[23] != "true"
                || totals[1] != counts.accepted
                || totals[2] != counts.failed
                || totals[3] > counts.unattempted
                || totals[4] != counts.unresolved
                || totals[5] != bytes
            {
                return Err(INVALID);
            }
            end = true;
        } else {
            if none
                || &row[4] != "0"
                || !row[23].is_empty()
                || values[1..5].iter().try_fold(0u64, |a, b| a.checked_add(*b)) != Some(values[0])
            {
                return Err(INVALID);
            }
            let empty = |start| row.iter().take(17).skip(start).all(str::is_empty);
            if &row[5] != "path" && values != [0; 6] {
                return Err(INVALID);
            }
            let nic = &row[6];
            let identity = row
                .iter()
                .skip(7)
                .take(7)
                .map(str::to_owned)
                .collect::<Vec<_>>();
            match &row[5] {
                "path" if nics.is_empty() => {
                    let endpoint = &row[14];
                    let ip = row[15].parse::<Ipv4Addr>().map_err(|_| INVALID)?;
                    let port = row[16].parse::<u16>().map_err(|_| INVALID)?;
                    if nic.is_empty()
                        || row[7].parse::<Ipv4Addr>().is_err()
                        || endpoints.get(endpoint) != Some(&port)
                        || !paths.insert((nic.to_owned(), endpoint.to_owned()))
                        || sources
                            .entry(nic.to_owned())
                            .or_insert_with(|| identity.clone())
                            != &identity
                        || destinations
                            .insert(endpoint.to_owned(), ip)
                            .is_some_and(|prev| prev != ip)
                    {
                        return Err(INVALID);
                    }
                }
                "nic"
                    if empty(14)
                        && sources.get(nic) == Some(&identity)
                        && nics.insert(nic.to_owned()) => {}
                "none"
                    if empty(6)
                        && nics.len() == sources.len()
                        && destinations.len() == endpoints.len() =>
                {
                    none = true
                }
                _ => return Err(INVALID),
            }
            let sums = totals.iter_mut().chain(&mut routes);
            for (sum, value) in sums.zip(values.into_iter().chain(moved)) {
                *sum = sum.checked_add(value).ok_or(INVALID)?;
            }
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
    row: &csv::StringRecord,
    rdma: Option<&PlannedRdma>,
    ops: &[OpType],
) -> Result<[u64; 2], &'static str> {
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
    // A DELETE has no payload, and a listing counts none. A mixed step does
    // not say what a path did.
    let done = number(18)?;
    let possible = match ops {
        [OpType::Delete | OpType::List] => sum == 0,
        [_] => sum == done,
        _ => sum <= done,
    };
    if !possible || (&row[5] == "path" && !device && moved[0] > 0) {
        return Err(INVALID);
    }
    // Smaller payloads never use RDMA. Without a fallback, a threshold of
    // zero leaves HTTP only for those that no buffer can hold. A stored
    // object can be smaller than its inventory says, a created one cannot.
    let least = moved[0].checked_mul(rdma.threshold);
    let created = !ops.contains(&OpType::Read) && ops.contains(&OpType::Create);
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
fn buffers(
    row: &csv::StringRecord,
    rdma: &PlannedRdma,
    [attempts, moved]: [u64; 2],
) -> Result<bool, &'static str> {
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
    use super::*;
    use crate::driver::paths::Planned;
    use std::io::Seek;
    #[test]
    fn reject_wrong_worker_incomplete_duplicate_or_unbalanced_paths() {
        let build = crate::build();
        let planned = Planned {
            endpoints: HashMap::from([("host".to_owned(), 9000)]),
            rdma: None,
        };
        let expected = Expected {
            integrity: None,
            index: 3,
            paths: Some(&planned),
            run: 9,
            id: "read",
            op: OpType::Read,
            ops: &[OpType::Read],
            build: &build,
            idle: false,
            output: false,
        };
        let counts = Counts {
            selected: 4,
            accepted: 1,
            failed: 1,
            unattempted: 1,
            unresolved: 1,
            found: None,
        };
        let path =
            "2,9,read,0,0,path,lo,127.0.0.1,,,,,,1,host,127.0.0.1,9000,4,1,1,1,1,16,,,,,,,,,";
        let nic = "2,9,read,0,0,nic,lo,127.0.0.1,,,,,,1,,,,0,0,0,0,0,0,,,,,,,,,";
        let none = "2,9,read,0,0,none,,,,,,,,,,,,0,0,0,0,0,0,,,,,,,,,";
        let end = "2,9,read,0,,end,,,,,,,,,,,,4,1,1,1,1,16,true,,,,,,,,";
        let data = format!("{HEADER}\n{path}\n{nic}\n{none}\n{end}\n");
        let verify = |data: &str| {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(data.as_bytes()).unwrap();
            file.rewind().unwrap();
            check(&expected, Some(file), &counts, [16, 1])
        };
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
        assert!(check(&expected, None, &counts, [16, 1]).is_err());
        assert!(verify(&data.replace("16,,,,,,,,,", "16,,,1,0,,,,,")).is_err());
    }

    #[test]
    fn rdma_columns_must_agree_with_the_payloads() {
        let build = crate::build();
        let planned = Planned {
            endpoints: HashMap::from([("host".to_owned(), 9000)]),
            rdma: Some(PlannedRdma {
                threshold: 16,
                fallback: false,
                device: true,
                reuse: true,
            }),
        };
        let mut expected = Expected {
            integrity: None,
            index: 0,
            paths: Some(&planned),
            run: 9,
            id: "read",
            op: OpType::Read,
            ops: &[OpType::Read],
            build: &build,
            idle: false,
            output: false,
        };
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
        let verify = |data: &str, expected: &Expected<'_>| {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(data.as_bytes()).unwrap();
            file.rewind().unwrap();
            let moved = match expected.ops {
                [OpType::Delete | OpType::List] => [0, 0],
                [_] => [48, 3],
                _ => [48, 2],
            };
            check(expected, Some(file), &counts, moved)
        };
        assert_eq!(
            verify(&data, &expected).unwrap().unwrap(),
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
            assert!(verify(&bad, &expected).is_err(), "{bad}");
        }
        // Three registered payloads hold at most 3 GiB.
        let full = |bytes: u64| {
            let data = data
                .replace(",48,", &format!(",{bytes},"))
                .replace(",,2,1,", ",,3,0,")
                .replace("0,0,1,2,0,0,1", "0,0,1,3,0,0,1");
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(data.as_bytes()).unwrap();
            file.rewind().unwrap();
            check(&expected, Some(file), &counts, [bytes, 3])
        };
        assert!(full(3 << 30).is_ok());
        assert!(full((3 << 30) + 1).is_err());
        // One interface may continue without its device, and then has no pool.
        let single = Planned {
            endpoints: planned.endpoints.clone(),
            rdma: Some(PlannedRdma {
                threshold: 16,
                fallback: true,
                device: false,
                reuse: true,
            }),
        };
        expected.paths = Some(&single);
        assert!(verify(&over_http, &expected).is_ok());
        let pooled = over_http.replace("0,0,0,0,0,0,0\n", "0,0,1,0,0,0,1\n");
        assert_ne!(pooled, over_http);
        assert!(verify(&pooled, &expected).is_err());
        expected.paths = Some(&planned);
        // A listing moves no object, whatever its replies hold.
        for ops in [&[OpType::Delete], &[OpType::List]] {
            expected.ops = ops;
            assert!(verify(&data, &expected).is_err());
            let bodyless = data
                .replace("48,,,2,1", "0,,,0,0")
                .replace("48,true,,2,1", "0,true,,0,0")
                // It takes no buffer after the one registered in advance.
                .replace("0,0,1,2,0,0,1", "0,0,1,0,0,0,1");
            assert!(verify(&bodyless, &expected).is_ok());
        }
        // One of three mixed operations had no payload. Only the end knows
        // that, a path moves at most as many as it accepted.
        expected.ops = &[OpType::Read, OpType::Stat];
        assert!(verify(&data, &expected).is_err());
        let mixed = |rdma: u64, http: u64| {
            data.replace("48,,,2,1", &format!("48,,,{rdma},{http}"))
                .replace("true,,2,1", &format!("true,,{rdma},{http}"))
        };
        assert!(verify(&mixed(1, 1), &expected).is_ok());
        assert!(verify(&mixed(2, 0), &expected).is_ok());
        for bad in [mixed(1, 0), mixed(2, 2), mixed(1, 3)] {
            assert!(verify(&bad, &expected).is_err(), "{bad}");
        }
    }
}
