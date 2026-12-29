//! Validate the worker-local context before assigning a controller ordinal.
use super::{Counts, Expected};
use crate::driver::paths::evidence::HEADER;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Write},
    net::Ipv4Addr,
    path::Path,
};

const INVALID: &str = "inconsistent worker NIC paths";

pub(super) type Endpoints = HashMap<String, u16>;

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
    bytes: u64,
) -> Result<Option<Vec<u8>>, &'static str> {
    let Some(endpoints) = expected.paths else {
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
    let mut totals = [0u64; 6];
    let mut sources = HashMap::new();
    let mut destinations = HashMap::new();
    let mut paths = HashSet::new();
    let mut nics = HashSet::new();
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
            || row.iter().skip(24).any(|s| !s.is_empty())
            || row.iter().any(|s| s.chars().any(char::is_control))
        {
            return Err(INVALID);
        }
        let mut values = [0u64; 6];
        for (n, cell) in values.iter_mut().zip(row.iter().skip(17)) {
            *n = cell.parse().map_err(|_| INVALID)?;
        }
        if &row[5] == "end" {
            if !none
                || !row[4].is_empty()
                || row.iter().take(17).skip(6).any(|s| !s.is_empty())
                || values != totals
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
            for (sum, value) in totals.iter_mut().zip(values) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Seek;
    #[test]
    fn reject_wrong_worker_incomplete_duplicate_or_unbalanced_paths() {
        let build = crate::build();
        let endpoints = HashMap::from([("host".to_owned(), 9000)]);
        let expected = Expected {
            index: 3,
            paths: Some(&endpoints),
            run: 9,
            id: "read",
            op: spt_core::OpType::Read,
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
            check(&expected, Some(file), &counts, 16)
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
        assert!(check(&expected, None, &counts, 16).is_err());
    }
}
