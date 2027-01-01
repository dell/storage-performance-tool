use std::io;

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
pub fn pin_current_thread(cpu: usize) -> io::Result<()> {
    keep_current_thread(&[cpu])
}

/// Lets the calling OS thread run on these CPUs only.
#[cfg(target_os = "linux")]
pub fn keep_current_thread(cpus: &[usize]) -> io::Result<()> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        for cpu in cpus {
            libc::CPU_SET(*cpu, &mut set);
        }
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn keep_current_thread(_cpus: &[usize]) -> io::Result<()> {
    Ok(())
}
