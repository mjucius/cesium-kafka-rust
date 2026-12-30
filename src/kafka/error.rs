use super::ffi;
use std::fmt;

/// The error codes the engine tells apart. Negative ones are raised by the client itself.
pub mod code {
    pub const TRANSPORT: i32 = -195;
    pub const MSG_TIMED_OUT: i32 = -192;
    pub const PARTITION_EOF: i32 = -191;
    pub const ALL_BROKERS_DOWN: i32 = -187;
    pub const TIMED_OUT: i32 = -185;
    pub const QUEUE_FULL: i32 = -184;
    pub const STATE: i32 = -172;
    pub const TIMED_OUT_QUEUE: i32 = -166;
    pub const OUTDATED: i32 = -167;
    pub const INVALID_ARG: i32 = -186;
    pub const FATAL: i32 = -150;
    pub const AUTHENTICATION: i32 = -169;
    pub const MAX_POLL_EXCEEDED: i32 = -147;
    pub const AUTO_OFFSET_RESET: i32 = -140;
    pub const INVALID_DIFFERENT_RECORD: i32 = -138;
    pub const OFFSET_OUT_OF_RANGE: i32 = 1;
    pub const INVALID_MSG: i32 = 2;
    pub const UNKNOWN_TOPIC_OR_PART: i32 = 3;
    pub const MSG_SIZE_TOO_LARGE: i32 = 10;
    pub const OFFSET_METADATA_TOO_LARGE: i32 = 12;
    pub const TOPIC_AUTHORIZATION_FAILED: i32 = 29;
    pub const GROUP_AUTHORIZATION_FAILED: i32 = 30;
    pub const CLUSTER_AUTHORIZATION_FAILED: i32 = 31;
    pub const INVALID_TIMESTAMP: i32 = 32;
    pub const UNSUPPORTED_VERSION: i32 = 35;
    pub const TOPIC_ALREADY_EXISTS: i32 = 36;
    pub const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i32 = 53;
    pub const SECURITY_DISABLED: i32 = 54;
    pub const FENCED_INSTANCE_ID: i32 = 82;
    pub const INVALID_RECORD: i32 = 87;
    pub const UNSTABLE_OFFSET_COMMIT: i32 = 88;
    pub const TRANSACTION_ABORTABLE: i32 = 120;
    pub const UNKNOWN_TOPIC_ID: i32 = 100;
    pub const INCONSISTENT_TOPIC_ID: i32 = 103;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub code: i32,
    pub message: String,
    /// The client is unusable from here on.
    pub fatal: bool,
    /// The same call may be repeated.
    pub retriable: bool,
    /// The transaction can only be aborted.
    pub abortable: bool,
}

impl Error {
    pub fn from_code(code: i32) -> Self {
        // SAFETY: the function accepts any integer and returns a static string.
        let message = unsafe { ffi::string(ffi::err2str(code)) };
        Error { code, message, fatal: code == code::FATAL, retriable: false, abortable: false }
    }

    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Error { message: message.into(), ..Self::from_code(code) }
    }

    pub(super) fn check(code: i32) -> Result<(), Error> {
        if code == 0 { Ok(()) } else { Err(Self::from_code(code)) }
    }

    /// Takes ownership of a returned error object. Null means success.
    ///
    /// # Safety
    /// `error` must be null or an error object that nothing else will free.
    pub(super) unsafe fn take(error: *mut ffi::NativeError) -> Result<(), Error> {
        if error.is_null() {
            return Ok(());
        }
        // SAFETY: the object is live until the destroy call.
        unsafe {
            let e = Error {
                code: ffi::error_code(error),
                message: ffi::string(ffi::rd_kafka_error_string(error)),
                fatal: ffi::rd_kafka_error_is_fatal(error) != 0,
                retriable: ffi::rd_kafka_error_is_retriable(error) != 0,
                abortable: ffi::rd_kafka_error_txn_requires_abort(error) != 0,
            };
            ffi::rd_kafka_error_destroy(error);
            Err(e)
        }
    }

    pub fn name(&self) -> String {
        // SAFETY: as in `from_code`.
        unsafe { ffi::string(ffi::err2name(self.code)) }
    }

    /// No permission: retrying cannot help until an operator acts.
    pub fn is_authorization(&self) -> bool {
        matches!(
            self.code,
            code::TOPIC_AUTHORIZATION_FAILED
                | code::GROUP_AUTHORIZATION_FAILED
                | code::CLUSTER_AUTHORIZATION_FAILED
                | code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.name())
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_match_the_library() {
        for (code, name) in [
            (code::TRANSPORT, "_TRANSPORT"),
            (code::MSG_TIMED_OUT, "_MSG_TIMED_OUT"),
            (code::PARTITION_EOF, "_PARTITION_EOF"),
            (code::ALL_BROKERS_DOWN, "_ALL_BROKERS_DOWN"),
            (code::TIMED_OUT, "_TIMED_OUT"),
            (code::QUEUE_FULL, "_QUEUE_FULL"),
            (code::STATE, "_STATE"),
            (code::TIMED_OUT_QUEUE, "_TIMED_OUT_QUEUE"),
            (code::OUTDATED, "_OUTDATED"),
            (code::FATAL, "_FATAL"),
            (code::AUTHENTICATION, "_AUTHENTICATION"),
            (code::MAX_POLL_EXCEEDED, "_MAX_POLL_EXCEEDED"),
            (code::AUTO_OFFSET_RESET, "_AUTO_OFFSET_RESET"),
            (code::INVALID_DIFFERENT_RECORD, "_INVALID_DIFFERENT_RECORD"),
            (code::OFFSET_OUT_OF_RANGE, "OFFSET_OUT_OF_RANGE"),
            (code::INVALID_MSG, "INVALID_MSG"),
            (code::UNKNOWN_TOPIC_OR_PART, "UNKNOWN_TOPIC_OR_PART"),
            (code::MSG_SIZE_TOO_LARGE, "MSG_SIZE_TOO_LARGE"),
            (code::OFFSET_METADATA_TOO_LARGE, "OFFSET_METADATA_TOO_LARGE"),
            (code::TOPIC_AUTHORIZATION_FAILED, "TOPIC_AUTHORIZATION_FAILED"),
            (code::GROUP_AUTHORIZATION_FAILED, "GROUP_AUTHORIZATION_FAILED"),
            (code::CLUSTER_AUTHORIZATION_FAILED, "CLUSTER_AUTHORIZATION_FAILED"),
            (code::INVALID_TIMESTAMP, "INVALID_TIMESTAMP"),
            (code::UNSUPPORTED_VERSION, "UNSUPPORTED_VERSION"),
            (code::TOPIC_ALREADY_EXISTS, "TOPIC_ALREADY_EXISTS"),
            (code::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "TRANSACTIONAL_ID_AUTHORIZATION_FAILED"),
            (code::SECURITY_DISABLED, "SECURITY_DISABLED"),
            (code::FENCED_INSTANCE_ID, "FENCED_INSTANCE_ID"),
            (code::INVALID_RECORD, "INVALID_RECORD"),
            (code::UNSTABLE_OFFSET_COMMIT, "UNSTABLE_OFFSET_COMMIT"),
            (code::TRANSACTION_ABORTABLE, "TRANSACTION_ABORTABLE"),
            (code::UNKNOWN_TOPIC_ID, "UNKNOWN_TOPIC_ID"),
            (code::INCONSISTENT_TOPIC_ID, "INCONSISTENT_TOPIC_ID"),
        ] {
            assert_eq!(Error::from_code(code).name(), name);
        }
        // An unknown broker code must be harmless.
        assert!(!Error::from_code(31_999).to_string().is_empty());
    }
}
