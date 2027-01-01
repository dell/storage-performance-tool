use super::*;
use std::net::{TcpListener, UdpSocket as Datagrams};
use std::sync::mpsc;
use std::thread;

const ID: [u8; 2] = [7, 9];
/// An answer without an error, and one from the server of the domain itself.
const FINE: [u8; 2] = [0x81, 0x80];
const LATE: Duration = Duration::from_secs(20);

fn wait<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(work)
}

fn labels(name: &str) -> Vec<u8> {
    let mut out = Vec::new();
    for label in name.split('.') {
        out.push(label.len() as u8);
        out.extend(label.as_bytes());
    }
    out.push(0);
    out
}

/// A record whose owner is `name`.
fn record(name: &str, kind: u16, value: &[u8]) -> Vec<u8> {
    let mut out = labels(name);
    out.extend(
        [kind, INTERNET, 0, 60, value.len() as u16]
            .map(u16::to_be_bytes)
            .concat(),
    );
    out.extend(value);
    out
}

/// The answer to a question with these flags and records.
fn answer(question: &[u8], flags: [u8; 2], records: &[Vec<u8>]) -> Vec<u8> {
    let (_, end) = name_at(question, HEADER).unwrap();
    let mut out = question[..2].to_vec();
    out.extend(flags);
    out.extend(
        [1, records.len() as u16, 0, 0]
            .map(u16::to_be_bytes)
            .concat(),
    );
    out.extend(&question[HEADER..end + 4]);
    out.extend(records.concat());
    out
}

fn said(flags: [u8; 2], records: &[Vec<u8>]) -> Option<Reply> {
    let asked = question(ID, "s3.example").unwrap();
    let data = answer(&asked, flags, records);
    assert!(answers(&data, &asked));
    read(&data, "s3.example")
}

/// A name server that has `reply` for each question, and the names that it
/// was asked for.
fn server(
    reply: impl Fn(&[u8]) -> Vec<Vec<u8>> + Send + 'static,
) -> (SocketAddrV4, mpsc::Receiver<String>) {
    let socket = Datagrams::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = socket.local_addr().unwrap().port();
    let (sender, names) = mpsc::channel();
    thread::spawn(move || {
        let mut data = [0; 512];
        while let Ok((size, client)) = socket.recv_from(&mut data) {
            let asked = &data[..size];
            if sender.send(name_at(asked, HEADER).unwrap().0).is_err() {
                return;
            }
            for one in reply(asked) {
                socket.send_to(&one, client).unwrap();
            }
        }
    });
    (SocketAddrV4::new(Ipv4Addr::LOCALHOST, port), names)
}

fn lookup(name: &str, servers: &[SocketAddrV4], time: Duration) -> Result<Ipv4Addr, Unresolved> {
    wait(Resolver::new(name, servers.to_vec(), time).lookup())
}

#[test]
fn a_question_has_the_name_and_room_for_a_large_answer() {
    let mut whole = vec![7, 9, 1, 0, 0, 1, 0, 0, 0, 0, 0, 1];
    whole.extend(b"\x02s3\x07example\x00\x00\x01\x00\x01");
    whole.extend([0, 0, 41, 16, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(question(ID, "s3.example"), Some(whole));
    let long = "a".repeat(63);
    assert!(question(ID, &long).is_some());
    assert_eq!(question(ID, &format!("{long}a")), None);
    // The root, which an alias can lead to.
    assert_eq!(question(ID, ""), None);
}

#[test]
fn a_name_may_point_back_but_never_ahead() {
    let data = b"\x07EXAMPLE\x00\x02S3\xc0\x00\xff\xc0\x0e\xc0\x0c";
    assert_eq!(name_at(data, 0), Some(("example".into(), 9)));
    assert_eq!(name_at(data, 9), Some(("s3.example".into(), 14)));
    // To itself, over the end, and a kind of label that nobody uses.
    assert_eq!(name_at(b"\xc0\x00", 0), None);
    assert_eq!(name_at(b"\x01a\xc0\x00", 0), None);
    assert_eq!(name_at(b"\x05abc", 0), None);
    // One label that looks like two.
    assert_eq!(name_at(b"\x03a.b\x00", 0), None);
    assert_eq!(name_at(b"\x80", 0), None);
    assert_eq!(name_at(b"", 0), None);
}

#[test]
fn only_the_answer_to_the_question_counts() {
    let asked = question(ID, "s3.example").unwrap();
    let good = answer(&asked, FINE, &[]);
    assert!(answers(&good, &asked));
    // The server may give the name back in another case.
    let mut case = good.clone();
    case[HEADER + 1] = b'S';
    assert!(answers(&case, &asked));
    // Another number, the question itself, no question, another name or type.
    for (at, value) in [
        (0, 8),
        (2, 1),
        (5, 0),
        (HEADER + 2, b'4'),
        (HEADER + 13, 28),
    ] {
        let mut bad = good.clone();
        bad[at] = value;
        assert!(!answers(&bad, &asked), "{at}");
    }
    for size in 0..good.len() {
        assert!(!answers(&good[..size], &asked), "{size}");
    }
    // Only a server that refuses the question does not repeat it.
    for code in 0..16 {
        let bare = [7, 9, 0x81, 0x80 | code, 0, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(answers(&bare, &asked), [1, 2, 4, 5].contains(&code));
    }
}

#[test]
fn an_answer_has_the_first_address_of_the_name() {
    let one = |owner, last| record(owner, A, &[192, 0, 2, last]);
    let alias = |owner, name| record(owner, CNAME, &labels(name));
    let found = |last| Some(Reply::Address(Ipv4Addr::new(192, 0, 2, last)));
    let nothing = |why| Some(Reply::Nothing(why));

    assert_eq!(
        said(FINE, &[one("s3.example", 7), one("s3.example", 8)]),
        found(7)
    );
    // Not that of another name, unless it is an alias in any order.
    assert_eq!(
        said(FINE, &[one("other.example", 7)]),
        nothing(Unresolved::NoAddress)
    );
    let chain = [
        one("b.example", 9),
        alias("a.example", "b.example"),
        alias("s3.example", "a.example"),
    ];
    assert_eq!(said(FINE, &chain), found(9));
    assert_eq!(
        said(FINE, &chain[1..]),
        Some(Reply::Alias("b.example".into()))
    );
    let circle = [
        alias("s3.example", "a.example"),
        alias("a.example", "s3.example"),
    ];
    assert_eq!(said(FINE, &circle), Some(Reply::Alias("s3.example".into())));
    // Other records do not matter, such as an IPv6 address.
    let six = record("s3.example", 28, &[0; 16]);
    assert_eq!(
        said(FINE, std::slice::from_ref(&six)),
        nothing(Unresolved::NoAddress)
    );
    assert_eq!(said(FINE, &[six, one("s3.example", 3)]), found(3));

    assert_eq!(said([0x85, 0x83], &[]), Some(Reply::Never));
    assert_eq!(said([0x81, 0x83], &[]), nothing(Unresolved::NotFound));
    assert_eq!(said([0x81, 0x82], &[]), nothing(Unresolved::ServerFailure));
    assert_eq!(said([0x83, 0x80], &[]), Some(Reply::Truncated));
    // A record that is not whole.
    assert_eq!(said(FINE, &[record("s3.example", A, &[1, 2, 3])]), None);
    assert_eq!(said(FINE, &[labels("s3.example")]), None);
    // More or less than the alias.
    let mut long = labels("a.example");
    long.push(0);
    assert_eq!(said(FINE, &[record("s3.example", CNAME, &long)]), None);
    long.truncate(long.len() - 2);
    let mut short = record("s3.example", CNAME, &long);
    short.push(0);
    assert_eq!(said(FINE, &[short]), None);
}

#[test]
fn a_lookup_asks_each_time() {
    let (address, names) = server(|asked| {
        let good = answer(asked, FINE, &[record("s3.example", A, &[192, 0, 2, 7])]);
        let mut other = good.clone();
        other[0] ^= 1;
        // What anyone else may send comes first.
        vec![b"?".to_vec(), other, good]
    });
    let resolver = Resolver::new("S3.Example.", vec![address], LATE);
    for _ in 0..2 {
        assert_eq!(wait(resolver.lookup()), Ok(Ipv4Addr::new(192, 0, 2, 7)));
        assert_eq!(names.recv().unwrap(), "s3.example");
    }
}

#[test]
fn this_host_needs_no_server() {
    for name in ["localhost", "LOCALHOST.", "a.b.localhost"] {
        assert_eq!(lookup(name, &[], LATE), Ok(Ipv4Addr::LOCALHOST));
    }
    assert_eq!(lookup("nolocalhost", &[], LATE), Err(Unresolved::NoAddress));
}

#[test]
fn an_alias_is_looked_up_too() {
    let (address, names) = server(|asked| {
        let (name, _) = name_at(asked, HEADER).unwrap();
        let record = match &*name {
            "s3.example" => record("s3.example", CNAME, &labels("a.example")),
            "a.example" => record("a.example", A, &[192, 0, 2, 4]),
            _ => record(&name, CNAME, &labels(&format!("x{name}"))),
        };
        vec![answer(asked, FINE, &[record])]
    });
    let found = lookup("s3.example", &[address], LATE);
    assert_eq!(found, Ok(Ipv4Addr::new(192, 0, 2, 4)));
    assert_eq!(
        names.try_iter().collect::<Vec<_>>(),
        ["s3.example", "a.example"]
    );
    // Not for ever.
    assert_eq!(lookup("x", &[address], LATE), Err(Unresolved::NoAddress));
    assert_eq!(names.try_iter().count(), ALIASES);
}

#[test]
fn the_next_server_is_asked_unless_the_name_cannot_exist() {
    let fixed = |flags: [u8; 2]| server(move |asked| vec![answer(asked, flags, &[])]);
    let (fails, _a) = fixed([0x81, 0x82]);
    let (empty, _b) = fixed(FINE);
    let (unknown, _c) = fixed([0x81, 0x83]);
    let (never, _d) = fixed([0x85, 0x83]);
    let (silent, asked) = server(|_| Vec::new());
    let (knows, _e) = server(|asked| {
        vec![answer(
            asked,
            FINE,
            &[record("s3.example", A, &[192, 0, 2, 5])],
        )]
    });
    let found = Ok(Ipv4Addr::new(192, 0, 2, 5));
    let soon = Duration::from_millis(900);
    let look = |servers: &[_]| lookup("s3.example", servers, soon);

    assert_eq!(look(&[fails, empty, unknown, knows]), found);
    assert_eq!(look(&[silent, knows]), found);
    assert_eq!(asked.try_iter().count(), 1);
    assert_eq!(look(&[never, knows]), Err(Unresolved::NotFound));
    // The reason is that of the last one.
    assert_eq!(look(&[fails, unknown]), Err(Unresolved::NotFound));
    assert_eq!(look(&[unknown, empty]), Err(Unresolved::NoAddress));
    assert_eq!(look(&[empty, fails]), Err(Unresolved::ServerFailure));
    assert_eq!(look(&[silent]), Err(Unresolved::Timeout));
}

#[test]
fn an_answer_that_is_too_long_comes_over_tcp() {
    use std::io::{Read, Write};
    let stream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = stream.local_addr().unwrap().port();
    // The same number may be taken for datagrams, but hardly ever is.
    let Ok(datagrams) = Datagrams::bind((Ipv4Addr::LOCALHOST, port)) else {
        return;
    };
    let server = thread::spawn(move || {
        for short in [false, true] {
            let mut data = [0; 512];
            let (size, client) = datagrams.recv_from(&mut data).unwrap();
            let reply = answer(&data[..size], [0x83, 0x80], &[]);
            datagrams.send_to(&reply, client).unwrap();
            let (mut stream, _) = stream.accept().unwrap();
            let mut length = [0; 2];
            stream.read_exact(&mut length).unwrap();
            let mut asked = vec![0; u16::from_be_bytes(length).into()];
            stream.read_exact(&mut asked).unwrap();
            assert_eq!(asked, data[..size]);
            let all: Vec<_> = (0..300)
                .map(|i| record("s3.example", A, &[192, 0, (i >> 8) as u8, i as u8]))
                .collect();
            let reply = answer(&asked, FINE, &all);
            stream
                .write_all(&(reply.len() as u16).to_be_bytes())
                .unwrap();
            let sent = if short { 40 } else { reply.len() };
            stream.write_all(&reply[..sent]).unwrap();
        }
    });
    let address = [SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)];
    let found = lookup("s3.example", &address, LATE);
    assert_eq!(found, Ok(Ipv4Addr::new(192, 0, 0, 0)));
    let cut = lookup("s3.example", &address, LATE);
    assert_eq!(cut, Err(Unresolved::ServerFailure));
    server.join().unwrap();
}

#[test]
fn the_servers_of_the_host_keep_their_order() {
    let text = "# nameserver 192.0.2.9\nsearch example\nnameserver 192.0.2.2\n\
                \tnameserver   192.0.2.1 # first\nnameserver ::1\nnameserver\noptions ndots:2\n";
    let servers = host_servers(text)
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    assert_eq!(servers, ["192.0.2.2:53", "192.0.2.1:53"]);
}
