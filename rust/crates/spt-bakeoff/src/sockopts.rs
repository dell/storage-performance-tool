//! Exact v5.17.4 socket options, dynamic CPU affinity (`sched_getaffinity`),
//! `getrusage(RUSAGE_SELF)` voluntary context switches, and `io_uring` dry-cycle probe.

use socket2::{Domain, Protocol, Socket, Type};
use spt_core::OpType;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

#[cfg(test)]
pub const BUFF_SIZE_MIN: usize = 4 * 1024;
#[cfg(test)]
pub const BUFF_SIZE_MAX: usize = 16 * 1024 * 1024;

/// Legacy `NettyStorageDriverBase.adjustIoBuffers` clamping formula (unused on live pooled sockets
/// in v5.17.4 because `MultiNodeConnPoolImpl` clones `Bootstrap` before `adjustIoBuffers()` runs).
#[cfg(test)]
pub fn io_buffer_sizes(op_type: OpType, object_size: usize) -> (usize, usize) {
    let clamped = object_size.clamp(BUFF_SIZE_MIN, BUFF_SIZE_MAX);
    match op_type {
        OpType::Create | OpType::Update => (clamped, BUFF_SIZE_MIN),
        OpType::Read => (BUFF_SIZE_MIN, clamped),
        _ => (BUFF_SIZE_MIN, BUFF_SIZE_MIN),
    }
}

/// Connects a TCP socket matching the effective live options of `v5.17.4` `NettyStorageDriverBase`
/// (`defaults-storage-net.yaml`: `TCP_NODELAY=true`, `SO_KEEPALIVE=true`, `SO_REUSEADDR=true`,
/// `SO_LINGER=0`, and OS-default TCP buffer autotuning because `rcvBuf=0`/`sndBuf=0` and
/// `MultiNodeConnPoolImpl` clones `Bootstrap` before `adjustIoBuffers()` runs).
#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub fn connect_configured_tcp(
    addr: SocketAddr,
    _op_type: OpType,
    _object_size: usize,
    connect_timeout: Duration,
) -> io::Result<TcpStream> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_nodelay(true)?;
    sock.set_keepalive(true)?;
    sock.set_reuse_address(true)?;
    sock.set_linger(Some(Duration::ZERO))?;

    sock.connect_timeout(&addr.into(), connect_timeout)?;
    let std_stream: TcpStream = sock.into();
    std_stream.set_nonblocking(true)?;
    Ok(std_stream)
}

/// Non-blocking async TCP connect matching effective live `v5.17.4` `NettyStorageDriverBase`
/// pooled socket options. Never blocks the Tokio reactor thread during handshake/reconnect storms.
pub async fn connect_configured_tcp_async(
    addr: SocketAddr,
    _op_type: OpType,
    _object_size: usize,
    connect_timeout: Duration,
) -> io::Result<tokio::net::TcpStream> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_nonblocking(true)?;
    sock.set_nodelay(true)?;
    sock.set_keepalive(true)?;
    sock.set_reuse_address(true)?;
    sock.set_linger(Some(Duration::ZERO))?;

    match sock.connect(&addr.into()) {
        Ok(()) => {}
        Err(e) if e.raw_os_error() == Some(libc::EINPROGRESS) => {}
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
        Err(e) => return Err(e),
    }

    let std_stream: TcpStream = sock.into();
    let tokio_stream = tokio::net::TcpStream::from_std(std_stream)?;
    tokio::time::timeout(connect_timeout, tokio_stream.writable())
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "tcp connect timeout"))??;
    if let Some(err) = tokio_stream.take_error()? {
        return Err(err);
    }
    Ok(tokio_stream)
}

/// Returns the CPUs currently allowed for this process via `sched_getaffinity`.
#[cfg(target_os = "linux")]
pub fn allowed_cpus() -> Vec<usize> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        let rc = libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set);
        if rc != 0 {
            return Vec::new();
        }
        let mut cpus = Vec::new();
        for cpu in 0..libc::CPU_SETSIZE as usize {
            if libc::CPU_ISSET(cpu, &set) {
                cpus.push(cpu);
            }
        }
        cpus
    }
}

#[cfg(not(target_os = "linux"))]
pub fn allowed_cpus() -> Vec<usize> {
    Vec::new()
}

/// Pins the calling OS thread to a single CPU core within the allowed cpuset.
#[cfg(target_os = "linux")]
pub fn pin_current_thread(cpu: usize) -> io::Result<()> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn pin_current_thread(_cpu: usize) -> io::Result<()> {
    Ok(())
}

/// Reads cumulative `ru_nvcsw` (voluntary context switches across all process threads, including exited ones).
#[cfg(unix)]
pub fn process_voluntary_ctxt_switches() -> u64 {
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0 {
            usage.ru_nvcsw.max(0) as u64
        } else {
            0
        }
    }
}

#[cfg(not(unix))]
pub fn process_voluntary_ctxt_switches() -> u64 {
    0
}

/// Probes whether `io_uring_setup` is permitted inside the current container/kernel seccomp profile.
#[cfg(target_os = "linux")]
pub fn probe_io_uring() -> Result<(), String> {
    #[repr(C)]
    struct IoUringParams {
        sq_entries: u32,
        cq_entries: u32,
        flags: u32,
        sq_thread_cpu: u32,
        sq_thread_idle: u32,
        features: u32,
        wq_fd: u32,
        resv: [u32; 3],
        sq_off: [u32; 10],
        cq_off: [u32; 10],
    }
    unsafe {
        let mut params: IoUringParams = std::mem::zeroed();
        let fd = libc::syscall(
            libc::SYS_io_uring_setup,
            16u32,
            &mut params as *mut IoUringParams,
        );
        if fd >= 0 {
            libc::close(fd as libc::c_int);
            Ok(())
        } else {
            let err = io::Error::last_os_error();
            Err(format!("io_uring_setup failed: {err}"))
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn probe_io_uring() -> Result<(), String> {
    Err("io_uring is Linux-only".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_sizes_match_netty_clamping() {
        assert_eq!(io_buffer_sizes(OpType::Create, 4096), (4096, 4096));
        assert_eq!(
            io_buffer_sizes(OpType::Create, 1_048_576),
            (1_048_576, 4096)
        );
        assert_eq!(io_buffer_sizes(OpType::Read, 1_048_576), (4096, 1_048_576));
        assert_eq!(
            io_buffer_sizes(OpType::Create, 64 * 1024 * 1024),
            (BUFF_SIZE_MAX, BUFF_SIZE_MIN)
        );
    }
}
