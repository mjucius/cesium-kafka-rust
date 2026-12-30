//! The librdkafka functions used here that deal in error codes, declared with `i32` codes.

pub use rdkafka_sys::*;
use std::ffi::{c_char, c_int, c_void};

pub type Handle = rd_kafka_t;
pub type List = rd_kafka_topic_partition_list_t;
pub type NativeError = rd_kafka_error_t;
pub type NativeMessage = rd_kafka_message_t;

unsafe extern "C" {
    #[link_name = "rd_kafka_error_code"]
    pub fn error_code(error: *const NativeError) -> i32;
    #[link_name = "rd_kafka_err2name"]
    pub fn err2name(err: i32) -> *const c_char;
    #[link_name = "rd_kafka_err2str"]
    pub fn err2str(err: i32) -> *const c_char;
    #[link_name = "rd_kafka_fatal_error"]
    pub fn fatal_error(rk: *mut Handle, text: *mut c_char, size: usize) -> i32;
    #[link_name = "rd_kafka_event_error"]
    pub fn event_error(event: *mut rd_kafka_event_t) -> i32;
    #[link_name = "rd_kafka_ConfigResource_error"]
    pub fn config_resource_error(config: *const rd_kafka_ConfigResource_t) -> i32;
    #[link_name = "rd_kafka_topic_result_error"]
    pub fn topic_result_error(result: *const rd_kafka_topic_result_t) -> i32;
    #[link_name = "rd_kafka_consumer_close"]
    pub fn consumer_close(rk: *mut Handle) -> i32;
    #[link_name = "rd_kafka_subscribe"]
    pub fn subscribe(rk: *mut Handle, topics: *const List) -> i32;
    #[link_name = "rd_kafka_assign"]
    pub fn assign(rk: *mut Handle, partitions: *const List) -> i32;
    #[link_name = "rd_kafka_pause_partitions"]
    pub fn pause_partitions(rk: *mut Handle, partitions: *mut List) -> i32;
    #[link_name = "rd_kafka_resume_partitions"]
    pub fn resume_partitions(rk: *mut Handle, partitions: *mut List) -> i32;
    #[link_name = "rd_kafka_committed"]
    pub fn committed(rk: *mut Handle, partitions: *mut List, timeout_ms: c_int) -> i32;
    #[link_name = "rd_kafka_position"]
    pub fn position(rk: *mut Handle, partitions: *mut List) -> i32;
    #[link_name = "rd_kafka_flush"]
    pub fn flush(rk: *mut Handle, timeout_ms: c_int) -> i32;
    #[link_name = "rd_kafka_purge"]
    pub fn purge(rk: *mut Handle, flags: c_int) -> i32;
    #[link_name = "rd_kafka_header_remove"]
    pub fn header_remove(headers: *mut rd_kafka_headers_t, name: *const c_char) -> i32;
    #[link_name = "rd_kafka_header_add"]
    pub fn header_add(
        headers: *mut rd_kafka_headers_t,
        name: *const c_char,
        name_size: isize,
        value: *const c_void,
        value_size: isize,
    ) -> i32;
    #[link_name = "rd_kafka_header_get_all"]
    pub fn header_get_all(
        headers: *const rd_kafka_headers_t,
        index: usize,
        name: *mut *const c_char,
        value: *mut *const c_void,
        size: *mut usize,
    ) -> i32;
    #[link_name = "rd_kafka_message_headers"]
    pub fn message_headers(message: *const NativeMessage, headers: *mut *mut rd_kafka_headers_t) -> i32;
    #[link_name = "rd_kafka_conf_set_rebalance_cb"]
    pub fn conf_set_rebalance_cb(
        conf: *mut rd_kafka_conf_t,
        cb: Option<unsafe extern "C" fn(*mut Handle, i32, *mut List, *mut c_void)>,
    );
}

/// The error code of a message. Read as an integer: see the module rules.
///
/// # Safety
/// `message` must point to a live message.
pub unsafe fn message_error(message: *const NativeMessage) -> i32 {
    unsafe { (&raw const (*message).err).cast::<i32>().read() }
}

/// # Safety
/// `text` must be null or a NUL-terminated string that lives for the call.
pub unsafe fn string(text: *const c_char) -> String {
    if text.is_null() {
        return String::new();
    }
    unsafe { std::ffi::CStr::from_ptr(text) }.to_string_lossy().into_owned()
}

/// # Safety
/// `data` must be null or point to `len` readable bytes that live for `'a`.
pub unsafe fn bytes<'a>(data: *const c_void, len: usize) -> Option<&'a [u8]> {
    if data.is_null() { None } else { Some(unsafe { std::slice::from_raw_parts(data.cast(), len) }) }
}

/// Milliseconds for a C timeout argument. Never negative, which would mean "forever".
pub fn millis(timeout: std::time::Duration) -> c_int {
    c_int::try_from(timeout.as_millis()).unwrap_or(c_int::MAX)
}
