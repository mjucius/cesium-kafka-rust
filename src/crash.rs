//! Named points in each transaction where a test build can be told to die at once, as in a power
//! failure. Without the `crashpoints` feature this compiles to nothing.
//!
//! `CESIUM_CRASH_POINT=D-2:3` aborts the process the third time it reaches point `D-2`.
//! `CESIUM_CRASH_POINT=D-2:3:/tmp/x` creates that file instead, and goes on once it is gone.

pub const INGEST_BEFORE_BEGIN: &str = "I-1";
pub const INGEST_AFTER_SENDS: &str = "I-2";
pub const INGEST_AFTER_OFFSETS: &str = "I-3";
pub const INGEST_AFTER_COMMIT: &str = "I-4";
pub const DISPATCH_BEFORE_BEGIN: &str = "D-1";
pub const DISPATCH_AFTER_OFFSETS: &str = "D-2";
pub const DISPATCH_AFTER_COMMIT: &str = "D-3";
/// The variable is exempt from the configuration overlay in test builds.
pub const VARIABLE: &str = "CESIUM_CRASH_POINT";

#[cfg(not(feature = "crashpoints"))]
#[inline(always)]
pub fn point(_: &str) {}

#[cfg(feature = "crashpoints")]
pub fn point(name: &str) {
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU32, Ordering};
    static ARMED: LazyLock<Option<(String, AtomicU32, Option<String>)>> = LazyLock::new(|| {
        let text = std::env::var(VARIABLE).ok()?;
        let mut parts = text.splitn(3, ':');
        let name = parts.next()?.to_owned();
        let count = parts.next().unwrap_or("1").parse().expect("CESIUM_CRASH_POINT=<point>:<count>[:<file>]");
        Some((name, AtomicU32::new(count), parts.next().map(str::to_owned)))
    });
    let Some((armed, left, file)) = &*ARMED else { return };
    if armed != name || left.fetch_sub(1, Ordering::SeqCst) != 1 {
        return;
    }
    let Some(file) = file else {
        eprintln!("crash point {name}");
        std::process::abort();
    };
    std::fs::write(file, name).expect("writable crash point file");
    while std::path::Path::new(file).exists() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}
