//! Named points in each transaction where a test build can be told to die at once, as in a power
//! failure. Without the `crashpoints` feature this compiles to nothing.
//!
//! `CESIUM_CRASH_POINT=D-2:3` aborts the process the third time it reaches point `D-2`.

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
    static ARMED: LazyLock<Option<(String, AtomicU32)>> = LazyLock::new(|| {
        let text = std::env::var(VARIABLE).ok()?;
        let (name, n) = text.split_once(':').unwrap_or((&text, "1"));
        Some((name.to_owned(), AtomicU32::new(n.parse().expect("CESIUM_CRASH_POINT=<point>:<count>"))))
    });
    if let Some((armed, left)) = &*ARMED {
        if armed == name && left.fetch_sub(1, Ordering::SeqCst) == 1 {
            eprintln!("crash point {name}");
            std::process::abort();
        }
    }
}
