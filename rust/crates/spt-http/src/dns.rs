//! One DNS lookup for each connection, for services that balance their load
//! with the answers. Nothing is cached or shared, and neither the hosts file
//! nor search domains count.

use rustls::crypto::{SecureRandom, aws_lc_rs};
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::timeout;

const PORT: u16 = 53;
const A: u16 = 1;
const CNAME: u16 = 5;
const OPT: u16 = 41;
const INTERNET: u16 = 1;
/// The largest answer over UDP that is asked for.
const DATAGRAM: u16 = 4096;
/// How many aliases may lead to an address in answers of their own.
const ALIASES: usize = 16;

/// Why a lookup has no address.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unresolved {
    Timeout,
    NotFound,
    NoAddress,
    ServerFailure,
}

impl Unresolved {
    pub fn name(self) -> &'static str {
        match self {
            Self::Timeout => "TIMEOUT",
            Self::NotFound => "NOT_FOUND",
            Self::NoAddress => "NO_ADDRESS",
            Self::ServerFailure => "SERVER_FAILURE",
        }
    }
}

pub struct Resolver {
    /// In lower case, without a dot at the end.
    name: String,
    servers: Vec<SocketAddr>,
    timeout: Duration,
    random: &'static dyn SecureRandom,
}

/// What a server said.
#[derive(Debug, Eq, PartialEq)]
enum Reply {
    Address(Ipv4Addr),
    /// The name is another one's alias, whose address is not there.
    Alias(String),
    /// The rest needs TCP.
    Truncated,
    Nothing(Unresolved),
    /// The server speaks for the domain, and the name is not there.
    Never,
}

impl Resolver {
    /// Look for `name` at the `servers`, in this order each time. `timeout`
    /// is for a whole lookup.
    pub fn new(name: &str, servers: Vec<SocketAddrV4>, timeout: Duration) -> Self {
        Self {
            name: name.trim_end_matches('.').to_ascii_lowercase(),
            servers: servers.into_iter().map(SocketAddr::V4).collect(),
            timeout,
            random: aws_lc_rs::default_provider().secure_random,
        }
    }

    /// The first IPv4 address of the answer.
    pub async fn lookup(&self) -> Result<Ipv4Addr, Unresolved> {
        // RFC 6761
        if self.name == "localhost" || self.name.ends_with(".localhost") {
            return Ok(Ipv4Addr::LOCALHOST);
        }
        let work = async {
            let mut name = self.name.clone();
            for _ in 0..ALIASES {
                match self.ask(&name).await? {
                    Reply::Address(address) => return Ok(address),
                    Reply::Alias(next) => name = next,
                    _ => break,
                }
            }
            Err(Unresolved::NoAddress)
        };
        timeout(self.timeout, work)
            .await
            .unwrap_or(Err(Unresolved::Timeout))
    }

    /// Ask one server after the other until one knows the name.
    async fn ask(&self, name: &str) -> Result<Reply, Unresolved> {
        let each = self.timeout / self.servers.len().max(1) as u32;
        let mut reason = Unresolved::NoAddress;
        for server in &self.servers {
            reason = match timeout(each, self.query(*server, name)).await {
                Err(_) => Unresolved::Timeout,
                Ok(Err(_)) => Unresolved::ServerFailure,
                Ok(Ok(Reply::Never)) => return Err(Unresolved::NotFound),
                Ok(Ok(Reply::Nothing(reason))) => reason,
                Ok(Ok(reply)) => return Ok(reply),
            };
        }
        Err(reason)
    }

    async fn query(&self, server: SocketAddr, name: &str) -> std::io::Result<Reply> {
        let garbage = || std::io::Error::other("invalid DNS answer");
        let mut id = [0; 2];
        self.random
            .fill(&mut id)
            .map_err(|_| std::io::Error::other("no random number"))?;
        let question = question(id, name).ok_or_else(garbage)?;
        // Each question has a port of its own.
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
        socket.connect(server).await?;
        socket.send(&question).await?;
        let mut data = vec![0; DATAGRAM.into()];
        let reply = loop {
            let size = socket.recv(&mut data).await?;
            // Anyone can send something that is not the answer.
            if answers(&data[..size], &question) {
                break read(&data[..size], name).ok_or_else(garbage)?;
            }
        };
        if reply != Reply::Truncated {
            return Ok(reply);
        }
        let mut stream = TcpStream::connect(server).await?;
        let length = u16::try_from(question.len()).map_err(|_| garbage())?;
        let request = [&length.to_be_bytes(), &*question].concat();
        stream.write_all(&request).await?;
        let size = stream.read_u16().await?;
        data.resize(size.into(), 0);
        stream.read_exact(&mut data).await?;
        if !answers(&data, &question) {
            return Err(garbage());
        }
        match read(&data, name).ok_or_else(garbage)? {
            Reply::Truncated => Err(garbage()),
            reply => Ok(reply),
        }
    }
}

/// The IPv4 name servers in a `resolv.conf`, in its order.
pub fn host_servers(text: &str) -> Vec<SocketAddrV4> {
    text.lines()
        .filter_map(|line| {
            let mut words = line.split_ascii_whitespace();
            let address = (words.next()? == "nameserver").then(|| words.next())??;
            Some(SocketAddrV4::new(address.parse().ok()?, PORT))
        })
        .collect()
}

const HEADER: usize = 12;

/// Ask for the address of `name`, and for a large answer.
fn question(id: [u8; 2], name: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(HEADER + name.len() + 17);
    out.extend(id);
    // The server may ask others. One question and one additional record.
    out.extend([1, 0, 0, 1, 0, 0, 0, 0, 0, 1]);
    for label in name.split('.') {
        let length = u8::try_from(label.len()).ok();
        let length = length.filter(|n| (1..64).contains(n))?;
        out.push(length);
        out.extend(label.as_bytes());
    }
    out.push(0);
    out.extend([A, INTERNET].map(u16::to_be_bytes).concat());
    out.push(0);
    out.extend([OPT, DATAGRAM, 0, 0, 0].map(u16::to_be_bytes).concat());
    Some(out)
}

fn number(data: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_be_bytes(data.get(at..at + 2)?.try_into().ok()?))
}

/// The name at a place, in lower case, and where the data after it begins. A
/// label with a dot, which no host has, could be taken for two.
fn name_at(data: &[u8], mut at: usize) -> Option<(String, usize)> {
    let mut name = String::new();
    let mut end = None;
    // Each pointer has to lead back, so this ends.
    let mut limit = at;
    loop {
        let length = usize::from(*data.get(at)?);
        match length >> 6 {
            0 if length == 0 => return Some((name, end.unwrap_or(at + 1))),
            0 => {
                let label = data.get(at + 1..at + 1 + length)?;
                if label.contains(&b'.') {
                    return None;
                }
                if !name.is_empty() {
                    name.push('.');
                }
                name.extend(label.iter().map(|b| char::from(b.to_ascii_lowercase())));
                if name.len() > 1024 {
                    return None;
                }
                at += 1 + length;
            }
            3 => {
                let target = usize::from(number(data, at)? & 0x3fff);
                end.get_or_insert(at + 2);
                if target >= limit {
                    return None;
                }
                (at, limit) = (target, target);
            }
            _ => return None,
        }
    }
}

/// Whether `data` can only be the answer to `question`.
fn answers(data: &[u8], question: &[u8]) -> bool {
    let Some((asked, end)) = name_at(question, HEADER) else {
        return false;
    };
    if data.len() < HEADER || data[..2] != question[..2] || data[2] >> 3 != 0x10 {
        return false;
    }
    // A server that did not read or accept the question may leave it out.
    let refuses = matches!(data[3] & 15, 1 | 2 | 4 | 5);
    match number(data, 4) {
        Some(0) => refuses,
        Some(1) => name_at(data, HEADER).is_some_and(|(name, at)| {
            name == asked && data.get(at..at + 4) == question.get(end..end + 4)
        }),
        _ => false,
    }
}

/// What an answer says about `name`.
fn read(data: &[u8], name: &str) -> Option<Reply> {
    let (speaks, truncated, code) = (data[2] & 4 != 0, data[2] & 2 != 0, data[3] & 15);
    if truncated {
        return Some(Reply::Truncated);
    }
    match code {
        0 => {}
        3 if speaks => return Some(Reply::Never),
        3 => return Some(Reply::Nothing(Unresolved::NotFound)),
        _ => return Some(Reply::Nothing(Unresolved::ServerFailure)),
    }
    let (_, mut at) = name_at(data, HEADER)?;
    at += 4;
    let mut addresses = Vec::new();
    let mut aliases = HashMap::new();
    for _ in 0..number(data, 6)? {
        let (owner, after) = name_at(data, at)?;
        let (kind, class) = (number(data, after)?, number(data, after + 2)?);
        let length = usize::from(number(data, after + 8)?);
        let start = after + 10;
        let value = data.get(start..start + length)?;
        match (class, kind) {
            (INTERNET, A) => {
                let address: [u8; 4] = value.try_into().ok()?;
                addresses.push((owner, Ipv4Addr::from(address)));
            }
            (INTERNET, CNAME) => {
                let (alias, end) = name_at(data, start)?;
                if end != start + length {
                    return None;
                }
                aliases.entry(owner).or_insert(alias);
            }
            _ => {}
        }
        at = start + length;
    }
    let mut names = vec![name.to_owned()];
    while let Some(next) = aliases.remove(names.last()?) {
        names.push(next);
    }
    let address = addresses.iter().find(|(owner, _)| names.contains(owner));
    Some(match address {
        Some(&(_, address)) => Reply::Address(address),
        None if names.len() > 1 => Reply::Alias(names.pop()?),
        None => Reply::Nothing(Unresolved::NoAddress),
    })
}

#[cfg(test)]
mod tests;
