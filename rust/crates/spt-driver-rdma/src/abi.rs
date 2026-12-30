//! Linux glibc rdma-core ABI. Use the exported compatibility functions,
//! never a provider's private dispatch table or a header-only wrapper.
mod dc;
use crate::Refusal;
pub use dc::{Completed, Target, Transfer};
use std::{
    ffi::{CStr, c_char, c_int, c_void},
    ptr::NonNull,
    sync::Arc,
};

type Result<T> = std::result::Result<T, &'static str>;
type Ptr = *mut c_void;
struct Library(NonNull<c_void>);
// SAFETY: a dynamic library handle belongs to the process, not a thread.
unsafe impl Send for Library {}
// SAFETY: dlvsym may be called concurrently on one handle.
unsafe impl Sync for Library {}

impl Library {
    fn open(name: &CStr) -> Result<Self> {
        // SAFETY: all callers pass a fixed, NUL-terminated soname.
        let handle = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
        NonNull::new(handle)
            .map(Self)
            .ok_or("missing RDMA runtime library or dependency")
    }
    fn symbol(&self, name: &CStr, version: &CStr) -> Result<NonNull<c_void>> {
        // SAFETY: self holds a live handle. Both inputs are C strings.
        let address = unsafe { libc::dlvsym(self.0.as_ptr(), name.as_ptr(), version.as_ptr()) };
        NonNull::new(address).ok_or("incompatible versioned RDMA runtime symbol")
    }
}
impl Drop for Library {
    fn drop(&mut self) {
        // SAFETY: one close per successful open. The library outlives
        // all contexts and function pointers in use.
        unsafe {
            libc::dlclose(self.0.as_ptr());
        }
    }
}

type List = unsafe extern "C" fn(*mut c_int) -> *mut Ptr;
type FreeList = unsafe extern "C" fn(*mut Ptr);
type Name = unsafe extern "C" fn(Ptr) -> *const c_char;
type Create = unsafe extern "C" fn(Ptr) -> Ptr;
type Destroy = unsafe extern "C" fn(Ptr) -> c_int;
type Register = unsafe extern "C" fn(Ptr, Ptr, usize, c_int) -> Ptr;

// IBV_ACCESS_LOCAL_WRITE | REMOTE_WRITE | REMOTE_READ.
const ACCESS: u32 = 1 | 2 | 4;

pub struct Runtime {
    api: dc::Api,
    list: List,
    free_list: FreeList,
    name: Name,
    open: Create,
    close: Destroy,
    allocate: Create,
    release: Destroy,
    register: Register,
    deregister: Destroy,
    _libraries: [Library; 3],
}

impl Runtime {
    /// Resolve the complete required symbol set before opening a device.
    pub fn load() -> Result<Self> {
        crate::healthy()?;
        let verbs = Library::open(c"libibverbs.so.1")?;
        let mlx = Library::open(c"libmlx5.so.1")?;
        let cm = Library::open(c"librdmacm.so.1")?;
        let api = dc::Api::load(&verbs, &mlx)?;
        cm.symbol(c"rdma_create_event_channel", c"RDMACM_1.0")?;
        let symbol = |name| verbs.symbol(name, c"IBVERBS_1.1");
        // SAFETY: these are the IBVERBS_1.1 prototypes in verbs.h,
        // with opaque struct pointers represented by pointers to void.
        // The supported platforms use the POSIX dlsym function-pointer ABI.
        unsafe {
            use std::mem::transmute;
            Ok(Self {
                api,
                list: transmute::<Ptr, List>(symbol(c"ibv_get_device_list")?.as_ptr()),
                free_list: transmute::<Ptr, FreeList>(symbol(c"ibv_free_device_list")?.as_ptr()),
                name: transmute::<Ptr, Name>(symbol(c"ibv_get_device_name")?.as_ptr()),
                open: transmute::<Ptr, Create>(symbol(c"ibv_open_device")?.as_ptr()),
                close: transmute::<Ptr, Destroy>(symbol(c"ibv_close_device")?.as_ptr()),
                allocate: transmute::<Ptr, Create>(symbol(c"ibv_alloc_pd")?.as_ptr()),
                release: transmute::<Ptr, Destroy>(symbol(c"ibv_dealloc_pd")?.as_ptr()),
                register: transmute::<Ptr, Register>(symbol(c"ibv_reg_mr")?.as_ptr()),
                deregister: transmute::<Ptr, Destroy>(symbol(c"ibv_dereg_mr")?.as_ptr()),
                _libraries: [cm, mlx, verbs],
            })
        }
    }

    /// Only open the device selected by this worker's NIC plan.
    pub fn domain(self: &Arc<Self>, device: &str) -> std::result::Result<Domain, Refusal> {
        crate::healthy()?;
        let mut count = 0;
        // SAFETY: count is writable. A non-null result owns count devices
        // until free_list. The opened context holds its own reference.
        let devices = unsafe { (self.list)(&mut count) };
        if devices.is_null() {
            return Err(Refusal::last("cannot enumerate RDMA devices"));
        }
        let mut context = Err(Refusal::Unavailable("selected RDMA device not supported"));
        for i in 0..count {
            // SAFETY: i is inside this list. libibverbs owns device names
            // and keeps them NUL-terminated for the lifetime of the list.
            unsafe {
                let entry = *devices.add(i as usize);
                if entry.is_null() {
                    break;
                }
                let name = (self.name)(entry);
                if !name.is_null() && CStr::from_ptr(name).to_bytes() == device.as_bytes() {
                    if (self.api.supported)(entry) {
                        context = NonNull::new((self.open)(entry))
                            .ok_or_else(|| Refusal::last("cannot open selected RDMA device"));
                    }
                    break;
                }
            }
        }
        // SAFETY: no list entry is used after this point.
        unsafe {
            (self.free_list)(devices);
        }
        let context = context?;
        // SAFETY: the open call returned an owned context.
        let pd = unsafe { (self.allocate)(context.as_ptr()) };
        let Some(pd) = NonNull::new(pd) else {
            let refusal = Refusal::last("cannot allocate RDMA protection domain");
            // SAFETY: allocation failed and the context has no children.
            unsafe {
                if (self.close)(context.as_ptr()) != 0 {
                    crate::quarantine();
                    std::mem::forget(self.clone());
                    return Err(crate::QUARANTINED.into());
                }
            }
            return Err(refusal);
        };
        Ok(Domain {
            runtime: self.clone(),
            context,
            pd,
        })
    }
}

/// A protection domain borrows the runtime and owns the device context.
pub struct Domain {
    runtime: Arc<Runtime>,
    context: NonNull<c_void>,
    pd: NonNull<c_void>,
}

// SAFETY: "By default all verbs objects are safe for multi-threaded access"
// (ibv_alloc_td(3)), and this crate creates no thread domain. This is the
// only owner of both handles. It releases them once, after their last user.
unsafe impl Send for Domain {}
// SAFETY: as above. Shared callers only register and deregister memory.
unsafe impl Sync for Domain {}

impl Drop for Domain {
    fn drop(&mut self) {
        // SAFETY: regions borrow this domain. All registrations must
        // have ended before releasing the domain and device in that order.
        unsafe {
            if (self.runtime.release)(self.pd.as_ptr()) != 0
                || (self.runtime.close)(self.context.as_ptr()) != 0
            {
                // A live provider handle can still use code from these libraries.
                crate::quarantine();
                std::mem::forget(self.runtime.clone());
            }
        }
    }
}

impl super::Registrar for Domain {
    fn register(&self, mapping: &super::memory::Mapping, size: usize) -> Result<NonNull<c_void>> {
        crate::healthy()?;
        // SAFETY: the caller owns a mapping of at least size bytes and
        // retains it and the protection domain until deregistration.
        let mr = unsafe {
            (self.runtime.register)(
                self.pd.as_ptr(),
                mapping.address.as_ptr(),
                size,
                ACCESS as c_int,
            )
        };
        NonNull::new(mr).ok_or("RDMA memory registration failed")
    }
    unsafe fn deregister(&self, mr: NonNull<c_void>) -> bool {
        // SAFETY: caller supplies our live, quiescent registration once.
        unsafe { (self.runtime.deregister)(mr.as_ptr()) == 0 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_soname_or_version_fails_closed() {
        assert!(Library::open(c"libspt-no-such-rdma-runtime.so.0").is_err());
        let library = Library::open(c"libc.so.6").unwrap();
        assert!(library.symbol(c"malloc", c"IBVERBS_1.1").is_err());
        assert!(
            library
                .symbol(c"spt_no_such_symbol", c"GLIBC_2.2.5")
                .is_err()
        );
    }

    #[test]
    #[ignore = "needs glibc with libibverbs, libmlx5 and librdmacm"]
    fn installed_runtime_matches_and_absent_device_is_refused() {
        let runtime = Arc::new(Runtime::load().unwrap());
        assert!(runtime.domain("spt-no-such-device").is_err());
    }
}
