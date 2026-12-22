//! Read physical and cgroup memory from the worker's own namespace.
//! Do not fall back to host RAM when an applicable limit is unreadable.
use super::*;
use crate::pool::Capacity;

pub fn capacity() -> Result<Capacity, &'static str> {
    read(Path::new("/"))
}

const BAD_RAM: &str = "cannot determine physical memory";
const BAD_LIMIT: &str = "cannot determine cgroup memory limit";

fn read(root: &Path) -> Result<Capacity, &'static str> {
    let info = fs::read_to_string(root.join("proc/meminfo")).map_err(|_| BAD_RAM)?;
    let line = info
        .lines()
        .find_map(|s| s.strip_prefix("MemTotal:"))
        .ok_or(BAD_RAM)?;
    let mut words = line.split_whitespace();
    let mem_total_bytes = words
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .and_then(|kb| kb.checked_mul(1024))
        .filter(|n| *n > 0)
        .ok_or(BAD_RAM)?;
    if words.next() != Some("kB") || words.next().is_some() {
        return Err(BAD_RAM);
    }
    let membership = fs::read_to_string(root.join("proc/self/cgroup")).map_err(|_| BAD_LIMIT)?;
    let mounts = fs::read_to_string(root.join("proc/self/mountinfo")).map_err(|_| BAD_LIMIT)?;
    let mut unified = None;
    let mut legacy = None;
    for line in membership.lines() {
        let mut fields = line.splitn(3, ':');
        let id = fields.next().ok_or(BAD_LIMIT)?;
        let controllers = fields.next().ok_or(BAD_LIMIT)?;
        let path = fields.next().ok_or(BAD_LIMIT)?;
        if id == "0" && controllers.is_empty() {
            unified = Some(path);
        } else if controllers.split(',').any(|s| s == "memory") {
            legacy = Some(path);
        }
    }
    // Hybrid hierarchies can still put memory on v1. The leaf's
    // hierarchical limit also covers ancestors outside a v1 mount.
    let cgroup_limit_bytes = if let Some(path) = legacy {
        let (mount, group, _) = locate(root, &mounts, path, true)?;
        let dir = mount.join(group);
        let stat = fs::read_to_string(dir.join("memory.stat")).map_err(|_| BAD_LIMIT)?;
        let inherited = stat
            .lines()
            .find_map(|s| s.strip_prefix("hierarchical_memory_limit "))
            .and_then(|s| s.trim().parse::<u64>().ok())
            .ok_or(BAD_LIMIT)?;
        let own = fs::read_to_string(dir.join("memory.limit_in_bytes"))
            .map_err(|_| BAD_LIMIT)?
            .trim()
            .parse::<u64>()
            .map_err(|_| BAD_LIMIT)?;
        let value = inherited.min(own);
        (value < 1 << 60).then_some(value)
    } else {
        let (mount, group, global) = locate(root, &mounts, unified.ok_or(BAD_LIMIT)?, false)?;
        v2(&mount, &group, global)?
    };
    Ok(Capacity {
        mem_total_bytes,
        cgroup_limit_bytes,
    })
}

// Membership and mount roots are in the same cgroup namespace. A
// container may bind only its own subtree. Never substitute a host root
// limit when the worker's membership is outside the visible hierarchy.
fn locate(
    root: &Path,
    mounts: &str,
    member: &str,
    legacy: bool,
) -> Result<(std::path::PathBuf, std::path::PathBuf, bool), &'static str> {
    let member = relative(member)?;
    // A mount stacked on the same target hides its parent. The parent
    // ID identifies the lower view regardless of mountinfo line order.
    let hidden: HashSet<_> = mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_ascii_whitespace();
            let parent = fields.nth(1)?;
            Some((parent, fields.nth(2)?))
        })
        .collect();
    let mut best = None;
    for line in mounts.lines() {
        let (left, right) = line.split_once(" - ").ok_or(BAD_LIMIT)?;
        let mut fields = right.split_ascii_whitespace();
        let kind = fields.next().ok_or(BAD_LIMIT)?;
        if legacy {
            if kind != "cgroup"
                || !fields
                    .next_back()
                    .is_some_and(|options| options.split(',').any(|s| s == "memory"))
            {
                continue;
            }
        } else if kind != "cgroup2" {
            continue;
        }
        let mut fields = left.split_ascii_whitespace();
        let unescape = |s: &str| {
            s.replace(r"\040", " ")
                .replace(r"\011", "\t")
                .replace(r"\012", "\n")
                .replace(r"\134", "\\")
        };
        let id = fields.next().ok_or(BAD_LIMIT)?;
        let base = unescape(fields.nth(2).ok_or(BAD_LIMIT)?);
        let target = fields.next().ok_or(BAD_LIMIT)?;
        if hidden.contains(&(id, target)) {
            continue;
        }
        // The kernel can also report host mounts above the namespace
        // root as /.. or /../.. . Never join these into a local path.
        let Ok(base) = relative(&base) else { continue };
        let Ok(group) = member.strip_prefix(base) else {
            continue;
        };
        let target = unescape(target);
        let mount = root.join(relative(&target)?);
        // Prefer the view with the most visible ancestors.
        let depth = base.components().count();
        if best.as_ref().is_none_or(|(old, _)| depth < *old) {
            best = Some((depth, (mount, group.to_owned(), depth == 0)));
        }
    }
    best.map(|(_, location)| location).ok_or(BAD_LIMIT)
}

fn relative(path: &str) -> Result<&Path, &'static str> {
    let path = Path::new(path.strip_prefix('/').ok_or(BAD_LIMIT)?);
    if path
        .components()
        .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        Ok(path)
    } else {
        Err(BAD_LIMIT)
    }
}

fn v2(mount: &Path, group: &Path, global: bool) -> Result<Option<u64>, &'static str> {
    let mut lowest = None;
    for path in group.ancestors() {
        let dir = mount.join(path);
        let text = match fs::read_to_string(dir.join("memory.max")) {
            Ok(t) => t,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // The global root lacks memory.max. A child without the
                // memory controller inherits its parent's limit.
                let controllers =
                    fs::read_to_string(dir.join("cgroup.controllers")).map_err(|_| BAD_LIMIT)?;
                if (path.parent().is_some() || !global)
                    && controllers.split_whitespace().any(|s| s == "memory")
                {
                    return Err(BAD_LIMIT);
                }
                continue;
            }
            Err(_) => return Err(BAD_LIMIT),
        };
        if text.trim() != "max" {
            let bytes = text.trim().parse::<u64>().map_err(|_| BAD_LIMIT)?;
            lowest = Some(lowest.map_or(bytes, |n: u64| n.min(bytes)));
        }
    }
    Ok(lowest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(root: &Path, name: &str, text: &str) {
        let path = root.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    #[test]
    fn include_visible_ancestors_and_refuse_partial_reads() {
        let tmp = tempfile::tempdir().unwrap();
        let r = tmp.path();
        put(r, "proc/meminfo", "MemTotal: 65536 kB\n");
        put(
            r,
            "proc/self/mountinfo",
            "1 2 0:1 / /sys/fs/cgroup ro - cgroup2 cgroup rw",
        );
        put(r, "proc/self/cgroup", "0::/outer/inner\n");
        put(r, "sys/fs/cgroup/cgroup.controllers", "memory cpu");
        put(r, "sys/fs/cgroup/outer/inner/memory.max", "max");
        assert_eq!(read(r), Err(BAD_LIMIT));
        put(r, "sys/fs/cgroup/outer/memory.max", "1048576");
        let cap = read(r).unwrap();
        assert_eq!(cap.mem_total_bytes, 64 << 20);
        assert_eq!(cap.cgroup_limit_bytes, Some(1 << 20));
        put(r, "sys/fs/cgroup/outer/inner/memory.max", "2097152");
        assert_eq!(read(r), Ok(cap));
        put(r, "sys/fs/cgroup/outer/memory.max", "max");
        assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(2 << 20));
        put(r, "sys/fs/cgroup/outer/inner/memory.max", "max");
        assert_eq!(read(r).unwrap().cgroup_limit_bytes, None);
        put(r, "sys/fs/cgroup/outer/memory.max", "bad");
        assert_eq!(read(r), Err(BAD_LIMIT));
        put(r, "proc/self/cgroup", "0::/../hidden\n");
        assert_eq!(read(r), Err(BAD_LIMIT));
        put(r, "proc/meminfo", "MemTotal: 18446744073709551615 kB");
        assert_eq!(read(r), Err(BAD_RAM));
    }

    #[test]
    fn only_visible_namespace_mounts_supply_capacity() {
        let tmp = tempfile::tempdir().unwrap();
        let r = tmp.path();
        put(r, "proc/meminfo", "MemTotal: 4096 kB\n");
        put(r, "proc/self/cgroup", "0::/worker");
        put(r, "cg/worker/memory.max", "1024");
        put(r, "cg/memory.max", "2048");
        let outside = "5 2 0:1 /../.. /host/cg ro - cgroup2 cgroup rw";
        let visible = "6 2 0:1 / /cg ro - cgroup2 cgroup rw";
        put(r, "proc/self/mountinfo", outside);
        assert_eq!(read(r), Err(BAD_LIMIT));
        for text in [
            format!("{outside}\n{visible}"),
            format!("{visible}\n{outside}"),
        ] {
            put(r, "proc/self/mountinfo", &text);
            assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(1024));
        }
        // A mount stacked on top of /cg hides the old membership root.
        let upper = "7 6 0:1 /worker /cg ro - cgroup2 cgroup rw";
        for text in [format!("{upper}\n{visible}"), format!("{visible}\n{upper}")] {
            put(r, "proc/self/mountinfo", &text);
            assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(2048));
        }
        put(r, "proc/self/cgroup", "4:memory:/one");
        put(
            r,
            "proc/self/mountinfo",
            "8 2 0:2 /one /memory ro - cgroup  rw,memory",
        );
        put(r, "memory/memory.stat", "hierarchical_memory_limit 512");
        put(r, "memory/memory.limit_in_bytes", "1024");
        assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(512));
    }

    #[test]
    fn mounted_subtrees_respect_the_membership_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let r = tmp.path();
        put(r, "proc/meminfo", "MemTotal: 16777216 kB\n");
        put(r, "proc/self/cgroup", "4:cpu,memory:/docker/abc\n");
        put(
            r,
            "proc/self/mountinfo",
            r"1 2 0:1 /docker/abc /cg\040memory ro - cgroup cgroup rw,cpu,memory",
        );
        put(r, "cg memory/memory.limit_in_bytes", "8589934592");
        put(
            r,
            "cg memory/memory.stat",
            "hierarchical_memory_limit 8589934592",
        );
        assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(8 << 30));
        put(r, "proc/self/cgroup", "4:cpu,memory:/docker/abcd\n");
        assert_eq!(read(r), Err(BAD_LIMIT));
        put(r, "proc/self/cgroup", "0::/docker/abc/worker\n");
        put(
            r,
            "proc/self/mountinfo",
            "1 2 0:1 /docker/abc /cg ro shared:3 - cgroup2 cgroup rw",
        );
        put(r, "cg/worker/memory.max", "max");
        put(r, "cg/cgroup.controllers", "memory cpu");
        assert_eq!(read(r), Err(BAD_LIMIT));
        put(r, "cg/memory.max", "4194304");
        assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(4194304));
        put(r, "proc/self/cgroup", "0::/other\n");
        assert_eq!(read(r), Err(BAD_LIMIT));
    }

    #[test]
    fn hybrid_uses_legacy_memory_hierarchy() {
        let tmp = tempfile::tempdir().unwrap();
        let r = tmp.path();
        put(r, "proc/meminfo", "MemTotal: 65536 kB\n");
        put(
            r,
            "proc/self/mountinfo",
            "1 2 0:1 / /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory",
        );
        put(r, "proc/self/cgroup", "0::/\n4:memory:/leaf\n");
        put(
            r,
            "sys/fs/cgroup/memory/leaf/memory.limit_in_bytes",
            "9223372036854771712",
        );
        assert_eq!(read(r), Err(BAD_LIMIT));
        put(
            r,
            "sys/fs/cgroup/memory/leaf/memory.stat",
            "hierarchical_memory_limit 4096",
        );
        assert_eq!(read(r).unwrap().cgroup_limit_bytes, Some(4096));
    }
}
