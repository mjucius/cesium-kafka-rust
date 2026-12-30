use super::conf::{Callbacks, Native, create, guard};
use super::error::{Error, code};
use super::ffi;
use super::props::Settings;
use super::tpl::{Offset, Partition, Tpl, elements};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::ffi::{CStr, CString, c_void};
use std::marker::PhantomData;
use std::rc::Rc;
use std::time::Duration;

/// A change of assignment that has already taken effect in the client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rebalance {
    Assigned(Vec<Partition>),
    Revoked(Vec<Partition>),
    /// Taken away without a chance to commit: the group has moved on.
    Lost(Vec<Partition>),
}

/// What one poll yields.
pub enum Polled {
    Message(Msg),
    Rebalance(Rebalance),
    /// The end of the partition, at this offset. Only with `enable.partition.eof`.
    End(Partition, i64),
    /// A problem with one partition, or with the client if there is none.
    Error(Option<Partition>, Error),
}

struct Shared {
    events: RefCell<VecDeque<Rebalance>>,
    /// Newly assigned partitions start at the end instead of at the committed offset.
    assign_at_end: bool,
}

pub struct Consumer {
    native: Rc<Native<Shared>>,
    /// Polled together with a rebalance that came before it.
    held: RefCell<Option<Polled>>,
}

impl Consumer {
    /// `assign_at_end`: the caller will seek newly assigned partitions to where they should start.
    /// They wait at the end meanwhile, and must not be moved before a record or `Polled::End` shows
    /// that they got there: the client repeats a lookup that was overtaken by a seek. Pausing them would be more obvious, but the client takes up
    /// to a second to act on a resume when nothing else is being fetched.
    pub fn new(settings: &Settings, assign_at_end: bool) -> Result<Self, Error> {
        let callbacks = Callbacks { rebalance: Some(on_rebalance), delivery: None };
        let native = create(settings, false, callbacks, Shared { events: RefCell::default(), assign_at_end })?;
        // SAFETY: a live consumer handle.
        Error::check(unsafe { ffi::rd_kafka_poll_set_consumer(native.handle) } as i32)?;
        Ok(Consumer { native: Rc::new(native), held: RefCell::new(None) })
    }

    fn rk(&self) -> *mut ffi::Handle {
        self.native.handle
    }

    pub fn subscribe(&self, topic: &str) -> Result<(), Error> {
        let list = Tpl::partitions(topic, &[-1])?;
        // SAFETY: live handle and list.
        Error::check(unsafe { ffi::subscribe(self.rk(), list.0) })
    }

    /// The next event, waiting up to `timeout` for one.
    pub fn poll(&self, timeout: Duration) -> Option<Polled> {
        if let Some(event) = self.next_event() {
            return Some(event);
        }
        if let Some(held) = self.held.take() {
            return Some(held);
        }
        // SAFETY: live handle. A returned message is owned by `Msg`, which keeps the client alive.
        let message = unsafe { ffi::rd_kafka_consumer_poll(self.rk(), ffi::millis(timeout)) };
        if message.is_null() {
            return self.next_event();
        }
        let polled = classify(Msg { ptr: message, _owner: self.native.clone() })?;
        // A rebalance served by this same call comes first: it happened before the message.
        if let Some(event) = self.next_event() {
            self.held.replace(Some(polled));
            return Some(event);
        }
        Some(polled)
    }

    /// Gives a partition a queue of its own: from now on `poll` no longer returns its records. The
    /// client reads ahead into it up to the configured limits and then waits for it to be emptied.
    pub fn split_off(&self, topic: &str, partition: i32) -> Result<PartitionQueue, Error> {
        let name = CString::new(topic).map_err(|_| Error::new(code::INVALID_ARG, "NUL in a topic name"))?;
        // SAFETY: live handle and name. The queue is owned by the wrapper, which keeps the client
        // alive. A null target ends the forwarding to the consumer's own queue.
        unsafe {
            let queue = ffi::rd_kafka_queue_get_partition(self.rk(), name.as_ptr(), partition);
            if queue.is_null() {
                return Err(Error::from_code(code::UNKNOWN_TOPIC_OR_PART));
            }
            ffi::rd_kafka_queue_forward(queue, std::ptr::null_mut());
            Ok(PartitionQueue { ptr: queue, owner: self.native.clone() })
        }
    }

    /// Has the client keep track of a topic's leaders for as long as the result lives. Without this
    /// it takes up to a second to find them when it starts to read, and it forgets them as soon as
    /// nothing of the topic is assigned any more.
    pub fn follow(&self, topic: &str) -> Result<Followed, Error> {
        let name = CString::new(topic).map_err(|_| Error::new(code::INVALID_ARG, "NUL in a topic name"))?;
        // SAFETY: live handle and name. A null configuration stands for the client's own.
        let ptr = unsafe { ffi::rd_kafka_topic_new(self.rk(), name.as_ptr(), std::ptr::null_mut()) };
        if ptr.is_null() {
            return Err(Error::from_code(code::INVALID_ARG));
        }
        Ok(Followed { ptr, _owner: self.native.clone() })
    }

    fn next_event(&self) -> Option<Polled> {
        self.native.state.events.borrow_mut().pop_front().map(Polled::Rebalance)
    }

    pub fn fatal_error(&self) -> Option<Error> {
        fatal_error(self.rk())
    }

    fn list_call(
        &self,
        topic: &str,
        partitions: &[i32],
        call: unsafe extern "C" fn(*mut ffi::Handle, *mut ffi::List) -> i32,
    ) -> Result<Vec<Offset>, Error> {
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        let list = Tpl::partitions(topic, partitions)?;
        // SAFETY: live handle and list.
        Error::check(unsafe { call(self.rk(), list.0) })?;
        checked(&list)
    }

    pub fn pause(&self, topic: &str, partitions: &[i32]) -> Result<(), Error> {
        self.list_call(topic, partitions, ffi::pause_partitions).map(drop)
    }

    pub fn resume(&self, topic: &str, partitions: &[i32]) -> Result<(), Error> {
        self.list_call(topic, partitions, ffi::resume_partitions).map(drop)
    }

    /// The offset after the last one handed out, or [`super::OFFSET_NONE`].
    pub fn position(&self, topic: &str, partitions: &[i32]) -> Result<Vec<Offset>, Error> {
        self.list_call(topic, partitions, ffi::position)
    }

    /// The group's committed offsets. Waits for open transactions that would change them.
    pub fn committed(&self, topic: &str, partitions: &[i32], timeout: Duration) -> Result<Vec<Offset>, Error> {
        let list = Tpl::partitions(topic, partitions)?;
        // SAFETY: live handle and list.
        Error::check(unsafe { ffi::committed(self.rk(), list.0, ffi::millis(timeout)) })?;
        checked(&list)
    }

    /// Replaces the whole assignment. For consumers that do not subscribe.
    pub fn assign(&self, topic: &str, offsets: impl IntoIterator<Item = Offset>) -> Result<(), Error> {
        let list = Tpl::of(topic, offsets)?;
        // SAFETY: live handle and list.
        Error::check(unsafe { ffi::assign(self.rk(), list.0) })
    }

    /// Adds partitions to the assignment. For consumers that do not subscribe.
    pub fn assign_more(&self, topic: &str, offsets: impl IntoIterator<Item = Offset>) -> Result<(), Error> {
        let list = Tpl::of(topic, offsets)?;
        // SAFETY: live handle and list. The returned error is owned by `take`.
        unsafe { Error::take(ffi::rd_kafka_incremental_assign(self.rk(), list.0)) }
    }

    /// Takes a partition out of the assignment. For consumers that do not subscribe.
    pub fn unassign(&self, topic: &str, partition: i32) -> Result<(), Error> {
        let list = Tpl::partitions(topic, &[partition])?;
        // SAFETY: as above.
        unsafe { Error::take(ffi::rd_kafka_incremental_unassign(self.rk(), list.0)) }
    }

    /// Moves partitions. Returns the ones that could not be moved yet.
    pub fn seek(&self, topic: &str, offsets: &[Offset], timeout: Duration) -> Result<Vec<(i32, Error)>, Error> {
        // A held message is from before the move.
        self.held.borrow_mut().take_if(|h| match h {
            Polled::Message(m) => offsets.iter().any(|o| o.partition == m.partition()),
            Polled::End(p, _) => offsets.iter().any(|o| o.partition == p.partition),
            _ => false,
        });
        let list = Tpl::of(topic, offsets.iter().cloned())?;
        // SAFETY: live handle and list. The returned error is owned by `take`.
        unsafe {
            Error::take(ffi::rd_kafka_seek_partitions(self.rk(), list.0, ffi::millis(timeout)))?;
            let failed = elements(list.0).into_iter().filter(|e| e.error != 0);
            Ok(failed.map(|e| (e.offset.partition, Error::from_code(e.error))).collect())
        }
    }

    /// Proof of group membership for committing offsets in a transaction, or `None` while this
    /// consumer is not a member in good standing. The broker does not check a commit that carries
    /// no member id, so such metadata must never be used.
    pub fn group_metadata(&self) -> Option<GroupMetadata> {
        // SAFETY: live handle. The metadata is owned by the wrapper.
        unsafe {
            let metadata = ffi::rd_kafka_consumer_group_metadata(self.rk());
            if metadata.is_null() {
                return None;
            }
            let metadata = GroupMetadata(metadata);
            let generation = ffi::rd_kafka_consumer_group_metadata_generation_id(metadata.0);
            let member = ffi::rd_kafka_consumer_group_metadata_member_id(metadata.0);
            let member_ok = !member.is_null() && !CStr::from_ptr(member).is_empty();
            // Asked last: if the assignment is lost after this, the generation above is stale and
            // the broker will reject it.
            let lost = ffi::rd_kafka_assignment_lost(self.rk()) != 0;
            (generation >= 0 && member_ok && !lost).then_some(metadata)
        }
    }

    /// Leaves the group (static members only disconnect) and stops the client's callbacks.
    fn close(&self) {
        // SAFETY: live handle. May call `on_rebalance`, whose state is still alive.
        let result = Error::check(unsafe { ffi::consumer_close(self.rk()) });
        if let Err(e) = result {
            log::warn!("closing a consumer: {e}");
        }
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.close();
    }
}

/// See [`Consumer::follow`].
pub struct Followed {
    ptr: *mut ffi::rd_kafka_topic_t,
    _owner: Rc<Native<Shared>>,
}

impl Drop for Followed {
    fn drop(&mut self) {
        // SAFETY: owned. The client outlives it.
        unsafe { ffi::rd_kafka_topic_destroy(self.ptr) };
    }
}

/// The records of one partition. See [`Consumer::split_off`].
pub struct PartitionQueue {
    ptr: *mut ffi::rd_kafka_queue_t,
    owner: Rc<Native<Shared>>,
}

impl PartitionQueue {
    pub fn poll(&self, timeout: Duration) -> Option<Polled> {
        // SAFETY: live queue. A returned message is owned by `Msg`, which keeps the client alive.
        let message = unsafe { ffi::rd_kafka_consume_queue(self.ptr, ffi::millis(timeout)) };
        if message.is_null() { None } else { classify(Msg { ptr: message, _owner: self.owner.clone() }) }
    }
}

impl Drop for PartitionQueue {
    fn drop(&mut self) {
        // SAFETY: owned.
        unsafe { ffi::rd_kafka_queue_destroy(self.ptr) };
    }
}

/// Tells records from the errors and events that arrive in the same form.
fn classify(message: Msg) -> Option<Polled> {
    // SAFETY: the message is live.
    Some(match unsafe { ffi::message_error(message.ptr) } {
        0 => Polled::Message(message),
        code::PARTITION_EOF => {
            let p = message.source()?;
            Polled::End(p, message.offset())
        }
        code => {
            let detail = message.value().map(|v| String::from_utf8_lossy(v).into_owned());
            let mut error = detail.map_or_else(|| Error::from_code(code), |d| Error::new(code, d));
            error.fatal |= fatal_error(message._owner.handle).is_some();
            Polled::Error(message.source(), error)
        }
    })
}

fn checked(list: &Tpl) -> Result<Vec<Offset>, Error> {
    // SAFETY: live list.
    let elements = unsafe { elements(list.0) };
    match elements.iter().find(|e| e.error != 0) {
        Some(e) => Err(Error::from_code(e.error)),
        None => Ok(elements.into_iter().map(|e| e.offset).collect()),
    }
}

pub fn fatal_error(rk: *mut ffi::Handle) -> Option<Error> {
    let mut text = [0; 512];
    // SAFETY: live handle and a buffer of the stated size.
    let code = unsafe { ffi::fatal_error(rk, text.as_mut_ptr(), text.len()) };
    // SAFETY: the library terminated the text.
    (code != 0).then(|| Error { fatal: true, ..Error::new(code, unsafe { ffi::string(text.as_ptr()) }) })
}

unsafe extern "C" fn on_rebalance(rk: *mut ffi::Handle, code: i32, partitions: *mut ffi::List, opaque: *mut c_void) {
    const ASSIGN: i32 = -175;
    guard(|| {
        // SAFETY: `opaque` is the consumer's `Shared`, alive until after the close. `partitions`
        // and `rk` are live for the callback.
        unsafe {
            let shared = &*opaque.cast::<Shared>();
            let list = elements(partitions).into_iter();
            let list: Vec<_> = list.map(|e| Partition { topic: e.topic, partition: e.offset.partition }).collect();
            let protocol = ffi::string(ffi::rd_kafka_rebalance_protocol(rk));
            let cooperative = protocol == "COOPERATIVE";
            let (event, result) = if code == ASSIGN {
                if shared.assign_at_end {
                    const END: i64 = -1;
                    for i in 0..(*partitions).cnt {
                        (*(*partitions).elems.offset(i as isize)).offset = END;
                    }
                }
                let result = if cooperative {
                    Error::take(ffi::rd_kafka_incremental_assign(rk, partitions))
                } else {
                    Error::check(ffi::assign(rk, partitions))
                };
                (Rebalance::Assigned(list), result)
            } else {
                let lost = ffi::rd_kafka_assignment_lost(rk) != 0;
                let result = if cooperative {
                    Error::take(ffi::rd_kafka_incremental_unassign(rk, partitions))
                } else {
                    Error::check(ffi::assign(rk, std::ptr::null()))
                };
                (if lost { Rebalance::Lost(list) } else { Rebalance::Revoked(list) }, result)
            };
            if let Err(e) = result {
                log::error!("applying a rebalance failed: {e}");
            }
            shared.events.borrow_mut().push_back(event);
            // Return from the poll now, not at the end of its timeout.
            ffi::rd_kafka_yield(rk);
        }
    });
}

pub struct GroupMetadata(pub(super) *mut ffi::rd_kafka_consumer_group_metadata_t);

impl Drop for GroupMetadata {
    fn drop(&mut self) {
        // SAFETY: owned.
        unsafe { ffi::rd_kafka_consumer_group_metadata_destroy(self.0) };
    }
}

/// A received record. Its bytes stay in the client's fetch buffer until it is dropped.
pub struct Msg {
    ptr: *mut ffi::NativeMessage,
    _owner: Rc<Native<Shared>>,
}

impl Drop for Msg {
    fn drop(&mut self) {
        // SAFETY: owned, and the client outlives it through `_owner`.
        unsafe { ffi::rd_kafka_message_destroy(self.ptr) };
    }
}

impl Msg {
    // SAFETY for the accessors: the message is live and immutable while `self` is. Fields are read
    // through the pointer, never through a reference to the whole struct: its error field may hold
    // a value that is not in the enum.

    fn source(&self) -> Option<Partition> {
        let m = self.ptr;
        let (rkt, partition) = unsafe { ((*m).rkt, (*m).partition) };
        (!rkt.is_null() && partition >= 0)
            .then(|| Partition { topic: unsafe { ffi::string(ffi::rd_kafka_topic_name(rkt)) }, partition })
    }

    pub fn partition(&self) -> i32 {
        unsafe { (*self.ptr).partition }
    }
    pub fn offset(&self) -> i64 {
        unsafe { (*self.ptr).offset }
    }
    pub fn key(&self) -> Option<&[u8]> {
        unsafe { ffi::bytes((*self.ptr).key, (*self.ptr).key_len) }
    }
    pub fn value(&self) -> Option<&[u8]> {
        unsafe { ffi::bytes((*self.ptr).payload, (*self.ptr).len) }
    }
    pub fn timestamp(&self) -> Option<i64> {
        let mut kind = ffi::rd_kafka_timestamp_type_t::RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
        let ts = unsafe { ffi::rd_kafka_message_timestamp(self.ptr, &mut kind) };
        (ts >= 0 && kind != ffi::rd_kafka_timestamp_type_t::RD_KAFKA_TIMESTAMP_NOT_AVAILABLE).then_some(ts)
    }

    /// The record's headers: `Ok(None)` if there are none, an error if they cannot be parsed.
    pub fn headers(&self) -> Result<Option<HeaderView<'_>>, Error> {
        const NOENT: i32 = -156;
        let mut headers = std::ptr::null_mut();
        match unsafe { ffi::message_headers(self.ptr, &mut headers) } {
            0 => Ok(Some(HeaderView { ptr: headers, _owner: PhantomData })),
            NOENT => Ok(None),
            code => Err(Error::from_code(code)),
        }
    }
}

#[derive(Clone, Copy)]
pub struct HeaderView<'a> {
    ptr: *mut ffi::rd_kafka_headers_t,
    _owner: PhantomData<&'a ()>,
}

impl<'a> HeaderView<'a> {
    pub fn iter(self) -> impl Iterator<Item = (&'a CStr, Option<&'a [u8]>)> {
        (0..).map_while(move |i| {
            let (mut name, mut value, mut size) = (std::ptr::null(), std::ptr::null(), 0);
            // SAFETY: the headers' owner lives for `'a`.
            unsafe {
                if ffi::header_get_all(self.ptr, i, &mut name, &mut value, &mut size) != 0 {
                    return None;
                }
                Some((CStr::from_ptr(name), ffi::bytes(value, size)))
            }
        })
    }

    pub fn to_owned(self) -> Headers {
        // SAFETY: live source headers.
        Headers(unsafe { ffi::rd_kafka_headers_copy(self.ptr) })
    }
}

/// An owned header list for an outgoing record.
pub struct Headers(pub(super) *mut ffi::rd_kafka_headers_t);

impl Drop for Headers {
    fn drop(&mut self) {
        // SAFETY: owned; producing forgets `self` once the client has taken over.
        unsafe { ffi::rd_kafka_headers_destroy(self.0) };
    }
}

impl Headers {
    pub fn new(capacity: usize) -> Self {
        // SAFETY: no preconditions.
        Headers(unsafe { ffi::rd_kafka_headers_new(capacity) })
    }

    pub fn view(&self) -> HeaderView<'_> {
        HeaderView { ptr: self.0, _owner: PhantomData }
    }

    pub fn remove(&mut self, name: &CStr) {
        // SAFETY: live list. "Not found" is fine.
        unsafe { ffi::header_remove(self.0, name.as_ptr()) };
    }

    pub fn add(&mut self, name: &str, value: &[u8]) {
        // SAFETY: the library copies both.
        let result = unsafe {
            ffi::header_add(self.0, name.as_ptr().cast(), name.len() as isize, value.as_ptr().cast(), value.len() as isize)
        };
        debug_assert_eq!(result, 0, "only fails on a read-only list");
    }
}
