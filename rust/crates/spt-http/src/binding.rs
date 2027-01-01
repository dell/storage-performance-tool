//! A planned IPv4 route is immutable for the entire life of a connection,
//! including reconnects. Admission probes both binds without contacting storage.
use super::{Endpoint, TcpSocket};
use socket2::SockRef;
use std::{io, net::Ipv4Addr, os::fd::AsRawFd, sync::Arc};

pub(super) struct Binding {
    device: Box<str>,
    source: Ipv4Addr,
    pub(super) remote: Ipv4Addr,
}

impl Binding {
    pub(super) fn apply(&self, socket: &TcpSocket) -> io::Result<()> {
        SockRef::from(socket).bind_device(Some(self.device.as_bytes()))?;
        // Reserve a port only once the destination is known. Otherwise
        // independent endpoint pairs exhaust the same source-port range.
        let enabled: libc::c_int = 1;
        // SAFETY: the socket remains borrowed and the option is a live
        // c_int of exactly the supplied length throughout setsockopt.
        let status = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_IP,
                libc::IP_BIND_ADDRESS_NO_PORT,
                std::ptr::from_ref(&enabled).cast(),
                size_of_val(&enabled) as libc::socklen_t,
            )
        };
        if status != 0 {
            return Err(io::Error::last_os_error());
        }
        socket.bind((self.source, 0).into())
    }
}

impl Endpoint {
    /// Pin the bucket-control destination while retaining kernel routing,
    /// the original TLS identity and negotiation log.
    pub fn control_ipv4(mut self, remote: Ipv4Addr) -> Self {
        // The lookup input is now a numeric literal. TLS uses self.name.
        self.host = remote.to_string();
        self
    }

    /// Pin the TCP destination. Keep the original hostname for TLS verification.
    pub fn bind_ipv4(
        mut self,
        device: &str,
        source: Ipv4Addr,
        remote: Ipv4Addr,
    ) -> Result<Self, String> {
        // Linux truncates a too-long device name and treats an empty name as unbind.
        if self.host.parse::<std::net::Ipv6Addr>().is_ok()
            || device.is_empty()
            || device.len() >= 16
            || device.contains('\0')
            || source.is_unspecified()
            || source.is_multicast()
            || source.is_broadcast()
            || remote.is_unspecified()
            || remote.is_multicast()
            || remote.is_broadcast()
        {
            return Err("invalid IPv4 network path".into());
        }
        let binding = Binding {
            device: device.into(),
            source,
            remote,
        };
        TcpSocket::new_v4()
            .and_then(|socket| binding.apply(&socket))
            .map_err(|e| format!("cannot bind IPv4 path to device and source ({})", e.kind()))?;
        self.binding = Some(Arc::new(binding));
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Options, Stream};
    use std::time::Duration;
    use tokio::net::TcpListener;

    #[test]
    fn admission_rejects_invalid_or_unavailable_routes() {
        let local = Ipv4Addr::LOCALHOST;
        let endpoint = Endpoint::new("localhost", 9000, Options::default()).unwrap();
        assert!(
            Endpoint::new("::1", 80, Options::default())
                .unwrap()
                .bind_ipv4("lo", local, local)
                .is_err()
        );
        for name in [
            "",
            "lo\0ignored",
            "lo_longer_than_ifname",
            "spt_no_such_nic",
        ] {
            assert!(endpoint.clone().bind_ipv4(name, local, local).is_err());
        }
        assert!(
            endpoint
                .clone()
                .bind_ipv4("lo", Ipv4Addr::UNSPECIFIED, local)
                .is_err()
        );
        assert!(
            endpoint
                .bind_ipv4("lo", local, Ipv4Addr::UNSPECIFIED)
                .is_err()
        );
    }

    #[tokio::test]
    async fn reconnects_keep_device_source_and_frozen_peer() {
        let local = Ipv4Addr::LOCALHOST;
        let source = Ipv4Addr::new(127, 0, 0, 2);
        let listener = TcpListener::bind((local, 0)).await.unwrap();
        let endpoint = Endpoint::new(
            "storage.invalid",
            listener.local_addr().unwrap().port(),
            Options::default(),
        )
        .unwrap()
        .bind_ipv4("lo", source, local)
        .unwrap();
        let probe = TcpSocket::new_v4().unwrap();
        endpoint.binding.as_ref().unwrap().apply(&probe).unwrap();
        assert_eq!(probe.local_addr().unwrap().port(), 0);
        for _ in 0..2 {
            let Stream::Plain(stream) = endpoint.open(None).await.unwrap() else {
                panic!()
            };
            let (_, peer) = listener.accept().await.unwrap();
            assert_eq!(peer.ip(), source);
            assert_eq!(
                SockRef::from(&stream).device().unwrap().as_deref(),
                Some(&b"lo"[..])
            );
        }
    }

    #[tokio::test]
    async fn claimed_request_never_connects_again() {
        let local = Ipv4Addr::LOCALHOST;
        let listener = TcpListener::bind((local, 0)).await.unwrap();
        let endpoint = Endpoint::new(
            "localhost",
            listener.local_addr().unwrap().port(),
            Options::default(),
        )
        .unwrap()
        .bind_ipv4("lo", local, local)
        .unwrap();
        let mut client = endpoint.connection();
        assert_eq!(
            client
                .request_connected(b"GET / HTTP/1.1\r\n\r\n", b"")
                .await
                .err()
                .as_deref(),
            Some("no acquired HTTP connection")
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn failed_frozen_address_never_retries_logical_host() {
        let local = Ipv4Addr::LOCALHOST;
        let listener = TcpListener::bind((local, 0)).await.unwrap();
        let endpoint = Endpoint::new(
            "127.0.0.1",
            listener.local_addr().unwrap().port(),
            Options::default(),
        )
        .unwrap()
        .bind_ipv4("lo", local, Ipv4Addr::new(127, 0, 0, 2))
        .unwrap();
        assert!(endpoint.open(None).await.is_err());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
    }
}
