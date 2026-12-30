//! Client creation and logging.

use super::error::Error;
use super::ffi;
use super::props::Settings;
use std::ffi::{CString, c_char, c_int, c_void};

struct Conf(*mut ffi::rd_kafka_conf_t);

impl Drop for Conf {
    fn drop(&mut self) {
        // SAFETY: owned, and not handed to a client (that path forgets `self`).
        unsafe { ffi::rd_kafka_conf_destroy(self.0) };
    }
}

pub enum Check {
    Ok,
    Unknown,
    Invalid,
}

impl Conf {
    fn new() -> Self {
        // SAFETY: no preconditions.
        Conf(unsafe { ffi::rd_kafka_conf_new() })
    }

    fn set(&self, key: &str, value: &str) -> Check {
        let (Ok(key), Ok(value)) = (CString::new(key), CString::new(value)) else { return Check::Invalid };
        let mut text = [0 as c_char; 256];
        // SAFETY: all pointers are valid for the call.
        let result = unsafe { ffi::rd_kafka_conf_set(self.0, key.as_ptr(), value.as_ptr(), text.as_mut_ptr(), text.len()) };
        match result {
            ffi::rd_kafka_conf_res_t::RD_KAFKA_CONF_OK => Check::Ok,
            ffi::rd_kafka_conf_res_t::RD_KAFKA_CONF_UNKNOWN => Check::Unknown,
            ffi::rd_kafka_conf_res_t::RD_KAFKA_CONF_INVALID => Check::Invalid,
        }
    }
}

/// Whether the client library would accept this property.
pub fn check_property(key: &str, value: &str) -> Check {
    Conf::new().set(key, value)
}

/// An owned native client and the state its callbacks use, which is freed after the client.
pub struct Native<S> {
    pub handle: *mut ffi::Handle,
    pub state: Box<S>,
}

impl<S> Drop for Native<S> {
    fn drop(&mut self) {
        // SAFETY: the last owner is gone, so no message, topic or call uses the handle. Consumers
        // have been closed by their own `Drop`.
        unsafe { ffi::rd_kafka_destroy_flags(self.handle, ffi::RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE as c_int) };
    }
}

#[derive(Default)]
pub struct Callbacks {
    pub rebalance: Option<unsafe extern "C" fn(*mut ffi::Handle, i32, *mut ffi::List, *mut c_void)>,
    pub delivery: Option<unsafe extern "C" fn(*mut ffi::Handle, *const ffi::NativeMessage, *mut c_void)>,
}

/// Creates a client. Callbacks receive a pointer to `state`, whose box never moves its content.
pub fn create<S>(settings: &Settings, producer: bool, callbacks: Callbacks, state: S) -> Result<Native<S>, Error> {
    let state = Box::new(state);
    let conf = Conf::new();
    for (key, value) in &settings.properties {
        if !matches!(conf.set(key, value), Check::Ok) {
            return Err(Error::new(-186, format!("the client library rejected the property {key}")));
        }
    }
    let mut text = [0 as c_char; 512];
    // SAFETY: the callbacks have the signatures the library expects, and `Native` keeps
    // the opaque pointer valid for the client's life. On success the client owns `conf`.
    unsafe {
        ffi::rd_kafka_conf_set_log_cb(conf.0, Some(on_log));
        ffi::rd_kafka_conf_set_error_cb(conf.0, Some(on_error));
        ffi::rd_kafka_conf_set_opaque(conf.0, (&raw const *state).cast_mut().cast());
        if callbacks.rebalance.is_some() {
            ffi::conf_set_rebalance_cb(conf.0, callbacks.rebalance);
        }
        if callbacks.delivery.is_some() {
            ffi::rd_kafka_conf_set_dr_msg_cb(conf.0, callbacks.delivery);
        }
        let kind = if producer { ffi::rd_kafka_type_t::RD_KAFKA_PRODUCER } else { ffi::rd_kafka_type_t::RD_KAFKA_CONSUMER };
        let handle = ffi::rd_kafka_new(kind, conf.0, text.as_mut_ptr(), text.len());
        if handle.is_null() {
            let reason = ffi::string(text.as_ptr());
            return Err(Error::new(-186, format!("could not create the {:?} client: {reason}", settings.client)));
        }
        std::mem::forget(conf);
        Ok(Native { handle, state })
    }
}

/// Lets a panic in a callback end the process instead of unwinding into C.
pub fn guard(f: impl FnOnce()) {
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).is_err() {
        std::process::abort();
    }
}

unsafe extern "C" fn on_log(rk: *const ffi::Handle, level: c_int, facility: *const c_char, text: *const c_char) {
    guard(|| {
        let level = match level {
            0..=3 => log::Level::Error,
            4 => log::Level::Warn,
            5 | 6 => log::Level::Info,
            _ => log::Level::Debug,
        };
        if log::log_enabled!(target: "librdkafka", level) {
            // SAFETY: the library passes valid strings, and `rk` is null or live.
            let (name, facility, text) = unsafe {
                let name = if rk.is_null() { String::new() } else { ffi::string(ffi::rd_kafka_name(rk)) };
                (name, ffi::string(facility), ffi::string(text))
            };
            log::log!(target: "librdkafka", level, "{name} {facility}: {text}");
        }
    });
}

unsafe extern "C" fn on_error(rk: *mut ffi::Handle, code: c_int, reason: *const c_char, _: *mut c_void) {
    guard(|| {
        // SAFETY: called with a live handle and a valid string.
        let (name, reason) = unsafe { (ffi::string(ffi::rd_kafka_name(rk)), ffi::string(reason)) };
        // Connection trouble is retried by the library. What matters surfaces from the calls.
        log::warn!(target: "librdkafka", "{name}: {} ({reason})", Error::from_code(code));
    });
}
