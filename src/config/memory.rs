//! How much memory this process may use.

use std::fs;
use std::path::Path;

/// The tightest cgroup limit that applies to this process, else the machine's memory.
pub fn memory_limit_bytes() -> u64 {
    let physical = fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
        let kb = m.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
        kb.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()
    });
    let physical = physical.map_or(1 << 30, |kb| kb * 1024);
    let groups = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    cgroup_limit(Path::new("/sys/fs/cgroup"), &groups).map_or(physical, |l| l.min(physical))
}

fn cgroup_limit(root: &Path, groups: &str) -> Option<u64> {
    let mut limits = Vec::new();
    for line in groups.lines() {
        let mut parts = line.splitn(3, ':');
        let (_, Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next()) else { continue };
        let (base, file) = match controllers {
            "" => (root.to_path_buf(), "memory.max"),
            c if c.split(',').any(|c| c == "memory") => (root.join("memory"), "memory.limit_in_bytes"),
            _ => continue,
        };
        // A limit on any ancestor applies too. Inside a container the path may not exist.
        for dir in Path::new(path.trim_start_matches('/')).ancestors() {
            if let Ok(text) = fs::read_to_string(base.join(dir).join(file)) {
                limits.extend(text.trim().parse::<u64>().ok());
            }
        }
    }
    limits.into_iter().min()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_the_tightest_ancestor() {
        let root = std::env::temp_dir().join(format!("cesium-cgroup-{}", std::process::id()));
        fs::create_dir_all(root.join("a/b")).unwrap();
        fs::write(root.join("a/memory.max"), "1000\n").unwrap();
        fs::write(root.join("a/b/memory.max"), "max\n").unwrap();
        assert_eq!(cgroup_limit(&root, "0::/a/b\n"), Some(1000));
        assert_eq!(cgroup_limit(&root, "0::/missing\n"), None);
        fs::remove_dir_all(&root).unwrap();
        assert!(memory_limit_bytes() > 1 << 20);
    }
}
