use crate::Prefix;
use std::{collections::HashMap, ffi::CStr, io, net::Ipv4Addr, ptr};

struct Addresses(*mut libc::ifaddrs);

impl Drop for Addresses {
    fn drop(&mut self) {
        // SAFETY: getifaddrs succeeded and this guard owns the list.
        unsafe { libc::freeifaddrs(self.0) }
    }
}

pub(super) fn bits(mask: Ipv4Addr) -> Option<u8> {
    let mask = mask.to_bits();
    (mask.leading_ones() + mask.trailing_zeros() == 32).then_some(mask.leading_ones() as u8)
}

// Linux gives getifaddrs the address label (e.g. eth0:1). The parent
// owns that address and participates in shared-subnet checks.
fn device(label: &str) -> &str {
    label.split_once(':').map_or(label, |(name, _)| name)
}

#[test]
fn labelled_addresses_belong_to_the_parent() {
    assert_eq!(device("eth3:1"), "eth3");
    assert_eq!(device("vlan.4"), "vlan.4");
}

pub(super) fn read() -> io::Result<HashMap<String, Vec<Prefix>>> {
    let mut head = ptr::null_mut();
    // SAFETY: head is writable. Only traverse a successful result.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let addresses = Addresses(head);
    let mut by_name = HashMap::<String, Vec<Prefix>>::new();
    let mut node = addresses.0;
    // SAFETY: the nodes, names and socket addresses belong to the guarded list.
    while let Some(item) = unsafe { node.as_ref() } {
        node = item.ifa_next;
        if item.ifa_name.is_null() {
            continue;
        }
        let ipv4 = |p: *const libc::sockaddr| {
            // SAFETY: these fields are nullable. AF_INET identifies sockaddr_in.
            unsafe {
                let addr = p.as_ref()?;
                if i32::from(addr.sa_family) != libc::AF_INET {
                    return None;
                }
                // Read only the address field, without assuming sockaddr_in
                // alignment for a buffer returned as sockaddr.
                let field = ptr::addr_of!((*p.cast::<libc::sockaddr_in>()).sin_addr.s_addr);
                Some(Ipv4Addr::from(field.read_unaligned().to_ne_bytes()))
            }
        };
        let Some(address) = ipv4(item.ifa_addr) else {
            continue;
        };
        let Some(length) = ipv4(item.ifa_netmask).and_then(bits) else {
            continue;
        };
        // SAFETY: non-null NUL-terminated name borrowed only until the copy.
        let name = unsafe { CStr::from_ptr(item.ifa_name) }
            .to_str()
            .map_err(|_| io::ErrorKind::InvalidData)?;
        by_name
            .entry(device(name).to_owned())
            .or_default()
            .push(Prefix::new(address, length).unwrap());
    }
    Ok(by_name)
}
