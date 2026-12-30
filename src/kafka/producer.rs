use super::conf::{Callbacks, Native, create, guard};
use super::consumer::{GroupMetadata, Headers, fatal_error};
use super::error::{Error, code};
use super::ffi;
use super::props::Settings;
use super::tpl::{Offset, Tpl, c_string};
use std::cell::RefCell;
use std::ffi::c_void;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// A record that was not delivered, by the tag it was sent with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure {
    pub tag: usize,
    pub code: i32,
}

/// A destination topic, resolved once.
pub struct Topic {
    ptr: *mut ffi::rd_kafka_topic_t,
    _owner: Rc<Native<Failures>>,
}

impl Drop for Topic {
    fn drop(&mut self) {
        // SAFETY: owned, and the client outlives it.
        unsafe { ffi::rd_kafka_topic_destroy(self.ptr) };
    }
}

pub struct Record<'a> {
    pub topic: &'a Topic,
    /// `None` leaves the choice to the partitioner.
    pub partition: Option<i32>,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    /// `None` means now.
    pub timestamp: Option<i64>,
    pub headers: Option<Headers>,
    /// Returned with a failure. Must not be zero.
    pub tag: usize,
}

type Failures = RefCell<Vec<Failure>>;

/// A transactional producer.
pub struct Producer {
    native: Rc<Native<Failures>>,
}

impl Producer {
    pub fn new(settings: &Settings) -> Result<Self, Error> {
        let callbacks = Callbacks { rebalance: None, delivery: Some(on_delivery) };
        Ok(Producer { native: Rc::new(create(settings, true, callbacks, Failures::default())?) })
    }

    fn rk(&self) -> *mut ffi::Handle {
        self.native.handle
    }

    pub fn topic(&self, name: &str) -> Result<Topic, Error> {
        let name = c_string(name)?;
        // SAFETY: live handle; a null configuration means the default.
        let ptr = unsafe { ffi::rd_kafka_topic_new(self.rk(), name.as_ptr(), std::ptr::null_mut()) };
        if ptr.is_null() {
            return Err(Error::new(-186, "the client library rejected a topic name"));
        }
        Ok(Topic { ptr, _owner: self.native.clone() })
    }

    /// Queues a record, copying it. Waits up to `patience` while the queue is full.
    pub fn send(&self, mut record: Record<'_>, patience: Duration) -> Result<(), Error> {
        let started = Instant::now();
        loop {
            match self.try_send(record) {
                Err((e, back)) if e.code == code::QUEUE_FULL && started.elapsed() < patience => {
                    record = back;
                    // SAFETY: live handle. Serves delivery reports, which frees queue space.
                    unsafe { ffi::rd_kafka_poll(self.rk(), 10) };
                }
                Err((e, _)) => return Err(e),
                Ok(()) => return Ok(()),
            }
        }
    }

    fn try_send<'a>(&self, record: Record<'a>) -> Result<(), (Error, Record<'a>)> {
        use ffi::rd_kafka_vtype_t as V;
        type U = ffi::rd_kafka_vu_s__bindgen_ty_1;
        type Mem = ffi::rd_kafka_vu_s__bindgen_ty_1__bindgen_ty_1;
        let mem = |b: Option<&[u8]>| Mem {
            ptr: b.map_or(std::ptr::null_mut(), |b| b.as_ptr().cast_mut().cast()),
            size: b.map_or(0, <[u8]>::len),
        };
        let vu = |vtype, u| ffi::rd_kafka_vu_t { vtype, u };
        let headers = record.headers.as_ref().map_or(std::ptr::null_mut(), |h| h.0);
        let args = [
            vu(V::RD_KAFKA_VTYPE_RKT, U { rkt: record.topic.ptr }),
            vu(V::RD_KAFKA_VTYPE_PARTITION, U { i32_: record.partition.unwrap_or(-1) }),
            vu(V::RD_KAFKA_VTYPE_MSGFLAGS, U { i: ffi::RD_KAFKA_MSG_F_COPY as i32 }),
            vu(V::RD_KAFKA_VTYPE_KEY, U { mem: mem(record.key) }),
            vu(V::RD_KAFKA_VTYPE_VALUE, U { mem: mem(record.value) }),
            vu(V::RD_KAFKA_VTYPE_TIMESTAMP, U { i64_: record.timestamp.unwrap_or(0) }),
            vu(V::RD_KAFKA_VTYPE_OPAQUE, U { ptr: record.tag as *mut c_void }),
            vu(V::RD_KAFKA_VTYPE_HEADERS, U { headers }),
        ];
        // The header argument is last, so it can be left out by shortening the array.
        let count = if headers.is_null() { args.len() - 1 } else { args.len() };
        // SAFETY: each argument has the field its type calls for. Key and value are copied. The
        // client takes the headers only on success.
        match unsafe { Error::take(ffi::rd_kafka_produceva(self.rk(), args.as_ptr(), count)) } {
            Ok(()) => {
                std::mem::forget(record.headers);
                Ok(())
            }
            Err(e) => Err((e, record)),
        }
    }

    /// Serves delivery reports without waiting.
    pub fn poll(&self) {
        // SAFETY: live handle.
        unsafe { ffi::rd_kafka_poll(self.rk(), 0) };
    }

    /// Waits until everything sent has been delivered or has failed.
    pub fn flush(&self, timeout: Duration) -> Result<(), Error> {
        // SAFETY: live handle.
        Error::check(unsafe { ffi::flush(self.rk(), ffi::millis(timeout)) })
    }

    /// The failures reported since the last call.
    pub fn take_failures(&self) -> Vec<Failure> {
        std::mem::take(&mut *self.native.state.borrow_mut())
    }

    pub fn has_failures(&self) -> bool {
        !self.native.state.borrow().is_empty()
    }

    pub fn fatal_error(&self) -> Option<Error> {
        fatal_error(self.rk())
    }

    // SAFETY for the rest: live handle and arguments; returned errors are owned by `take`.

    pub fn init_transactions(&self, timeout: Duration) -> Result<(), Error> {
        unsafe { Error::take(ffi::rd_kafka_init_transactions(self.rk(), ffi::millis(timeout))) }
    }

    pub fn begin(&self) -> Result<(), Error> {
        unsafe { Error::take(ffi::rd_kafka_begin_transaction(self.rk())) }
    }

    pub fn send_offsets(
        &self,
        topic: &str,
        offsets: impl IntoIterator<Item = Offset>,
        group: &GroupMetadata,
        timeout: Duration,
    ) -> Result<(), Error> {
        let list = Tpl::of(topic, offsets)?;
        unsafe {
            Error::take(ffi::rd_kafka_send_offsets_to_transaction(self.rk(), list.0, group.0, ffi::millis(timeout)))
        }
    }

    pub fn commit(&self, timeout: Duration) -> Result<(), Error> {
        unsafe { Error::take(ffi::rd_kafka_commit_transaction(self.rk(), ffi::millis(timeout))) }
    }

    pub fn abort(&self, timeout: Duration) -> Result<(), Error> {
        unsafe { Error::take(ffi::rd_kafka_abort_transaction(self.rk(), ffi::millis(timeout))) }
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        // Anything still queued belongs to a transaction that will not commit.
        const QUEUE_AND_INFLIGHT: i32 = 1 | 2;
        // SAFETY: live handle.
        unsafe {
            ffi::purge(self.rk(), QUEUE_AND_INFLIGHT);
            ffi::flush(self.rk(), 1_000);
        }
    }
}

unsafe extern "C" fn on_delivery(_: *mut ffi::Handle, message: *const ffi::NativeMessage, opaque: *mut c_void) {
    guard(|| {
        // SAFETY: `opaque` is the producer's failure list, and the message is live for the call.
        unsafe {
            let code = ffi::message_error(message);
            if code != 0 {
                let failures = &*opaque.cast::<Failures>();
                failures.borrow_mut().push(Failure { tag: (*message)._private as usize, code });
            }
        }
    });
}
