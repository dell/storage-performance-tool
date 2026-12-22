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
                Some(Ipv4Addr::from(
                    (*p.cast::<libc::sockaddr_in>())
                        .sin_addr
                        .s_addr
                        .to_ne_bytes(),
                ))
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
            .entry(name.to_owned())
            .or_default()
            .push(Prefix::new(address, length).unwrap());
    }
    Ok(by_name)
}
