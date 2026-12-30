use super::error::Error;
use super::ffi;
use std::ffi::{CString, c_int, c_void};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Partition {
    pub topic: String,
    pub partition: i32,
}

/// An offset for one partition of a known topic, with commit metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offset {
    pub partition: i32,
    pub offset: i64,
    pub metadata: String,
}

impl Offset {
    pub fn new(partition: i32, offset: i64) -> Self {
        Offset { partition, offset, metadata: String::new() }
    }
}

/// An owned native partition list.
pub struct Tpl(pub *mut ffi::List);

impl Drop for Tpl {
    fn drop(&mut self) {
        // SAFETY: owned.
        unsafe { ffi::rd_kafka_topic_partition_list_destroy(self.0) };
    }
}

pub fn c_string(text: &str) -> Result<CString, Error> {
    CString::new(text).map_err(|_| Error::new(-186, "a name contains a NUL byte"))
}

impl Tpl {
    pub fn new() -> Self {
        // SAFETY: no preconditions.
        Tpl(unsafe { ffi::rd_kafka_topic_partition_list_new(8) })
    }

    pub fn of(topic: &str, offsets: impl IntoIterator<Item = Offset>) -> Result<Self, Error> {
        let list = Tpl::new();
        let topic = c_string(topic)?;
        for o in offsets {
            // SAFETY: the returned element is valid until the next addition. The metadata copy is
            // allocated by the library, which frees it with the list.
            unsafe {
                let e = ffi::rd_kafka_topic_partition_list_add(list.0, topic.as_ptr(), o.partition);
                (*e).offset = o.offset;
                if !o.metadata.is_empty() {
                    let copy = ffi::rd_kafka_mem_malloc(std::ptr::null_mut(), o.metadata.len());
                    std::ptr::copy_nonoverlapping(o.metadata.as_ptr(), copy.cast::<u8>(), o.metadata.len());
                    (*e).metadata = copy;
                    (*e).metadata_size = o.metadata.len();
                }
            }
        }
        Ok(list)
    }

    pub fn partitions(topic: &str, partitions: &[i32]) -> Result<Self, Error> {
        Self::of(topic, partitions.iter().map(|p| Offset::new(*p, super::OFFSET_NONE)))
    }
}

pub struct Element {
    pub topic: String,
    pub offset: Offset,
    pub error: i32,
}

/// Copies a native list out.
///
/// # Safety
/// `list` must be null or a live list.
pub unsafe fn elements(list: *const ffi::List) -> Vec<Element> {
    if list.is_null() {
        return Vec::new();
    }
    // SAFETY: the library keeps `cnt` valid elements at `elems`.
    unsafe {
        (0..(*list).cnt)
            .map(|i| {
                let e = (*list).elems.offset(i as isize);
                let metadata = ffi::bytes((*e).metadata as *const c_void, (*e).metadata_size).unwrap_or(&[]);
                Element {
                    topic: ffi::string((*e).topic),
                    offset: Offset {
                        partition: (*e).partition,
                        offset: (*e).offset,
                        metadata: String::from_utf8_lossy(metadata).into_owned(),
                    },
                    error: (&raw const (*e).err).cast::<c_int>().read(),
                }
            })
            .collect()
    }
}
