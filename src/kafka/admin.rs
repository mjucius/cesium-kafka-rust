use super::conf::{Callbacks, Native, create};
use super::consumer::fatal_error;
use super::error::{Error, code};
use super::ffi;
use super::props::Settings;
use super::tpl::{Element, c_string, elements};
use crate::util::Uuid;
use std::collections::BTreeMap;
use std::ffi::c_char;
use std::time::{Duration, Instant};

/// Cluster administration. Usable from any thread.
pub struct Admin {
    native: Native<()>,
    timeout: Duration,
}

// SAFETY: librdkafka clients are thread-safe, every request here has its own reply queue, and there
// is no callback state.
unsafe impl Send for Admin {}
unsafe impl Sync for Admin {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicFacts {
    pub id: Uuid,
    pub partitions: i32,
}

struct Queue(*mut ffi::rd_kafka_queue_t);
impl Drop for Queue {
    fn drop(&mut self) {
        // SAFETY: owned.
        unsafe { ffi::rd_kafka_queue_destroy(self.0) };
    }
}

struct Event(*mut ffi::rd_kafka_event_t);
impl Drop for Event {
    fn drop(&mut self) {
        // SAFETY: owned.
        unsafe { ffi::rd_kafka_event_destroy(self.0) };
    }
}

struct Options(*mut ffi::rd_kafka_AdminOptions_t);
impl Drop for Options {
    fn drop(&mut self) {
        // SAFETY: owned.
        unsafe { ffi::rd_kafka_AdminOptions_destroy(self.0) };
    }
}

/// Which offset to look up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spec {
    Earliest,
    /// The end, including records of open transactions.
    HighWatermark,
    /// The end for a `read_committed` reader.
    LastStable,
    /// The first record at or after this time. Yields -1 if there is none.
    Timestamp(i64),
}

impl Admin {
    pub fn new(settings: &Settings, timeout: Duration) -> Result<Self, Error> {
        Ok(Admin { native: create(settings, true, Callbacks::default(), ())?, timeout })
    }

    pub fn fatal_error(&self) -> Option<Error> {
        fatal_error(self.native.handle)
    }

    /// Runs one request and hands its result event to `read`.
    fn request<T>(
        &self,
        op: ffi::rd_kafka_admin_op_t,
        what: &str,
        timeout: Duration,
        tune: impl FnOnce(*mut ffi::rd_kafka_AdminOptions_t),
        send: impl FnOnce(*mut ffi::Handle, *const ffi::rd_kafka_AdminOptions_t, *mut ffi::rd_kafka_queue_t),
        read: impl FnOnce(*mut ffi::rd_kafka_event_t) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let rk = self.native.handle;
        let name = |e: Error| Error { message: format!("{what}: {}", e.message), ..e };
        // SAFETY: live handle; the queue, options and event are owned by their wrappers.
        unsafe {
            let queue = Queue(ffi::rd_kafka_queue_new(rk));
            let options = Options(ffi::rd_kafka_AdminOptions_new(rk, op));
            let mut text = [0 as c_char; 128];
            ffi::rd_kafka_AdminOptions_set_request_timeout(options.0, ffi::millis(timeout), text.as_mut_ptr(), text.len());
            tune(options.0);
            send(rk, options.0, queue.0);
            // The client answers within the request timeout. The margin only guards against a hang.
            let deadline = Instant::now() + timeout + Duration::from_secs(5);
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                let event = ffi::rd_kafka_queue_poll(queue.0, ffi::millis(left));
                if event.is_null() {
                    if left.is_zero() {
                        return Err(name(Error::from_code(code::TIMED_OUT)));
                    }
                    continue;
                }
                let event = Event(event);
                let code = ffi::event_error(event.0);
                if code != 0 {
                    return Err(name(Error::new(code, ffi::string(ffi::rd_kafka_event_error_string(event.0)))));
                }
                return read(event.0).map_err(name);
            }
        }
    }

    /// The cluster id and the id of one live broker.
    fn cluster(&self) -> Result<(String, i32), Error> {
        self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECLUSTER,
            "describe cluster",
            self.timeout,
            |_| {},
            |rk, o, q| unsafe { ffi::rd_kafka_DescribeCluster(rk, o, q) },
            |event| unsafe {
                let result = ffi::rd_kafka_event_DescribeCluster_result(event);
                let id = ffi::string(ffi::rd_kafka_DescribeCluster_result_cluster_id(result));
                let mut n = 0;
                let nodes = ffi::rd_kafka_DescribeCluster_result_nodes(result, &mut n);
                if n == 0 {
                    return Err(Error::new(code::ALL_BROKERS_DOWN, "no live brokers"));
                }
                Ok((id, ffi::rd_kafka_Node_id(*nodes)))
            },
        )
    }

    pub fn cluster_id(&self) -> Result<String, Error> {
        let (id, _) = self.cluster()?;
        if id.is_empty() {
            return Err(Error::new(code::UNSUPPORTED_VERSION, "the cluster did not report a cluster id"));
        }
        Ok(id)
    }

    /// `None` if the topic does not exist.
    pub fn describe_topic(&self, topic: &str) -> Result<Option<TopicFacts>, Error> {
        let name = c_string(topic)?;
        let mut names = [name.as_ptr()];
        self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBETOPICS,
            &format!("describe topic {topic}"),
            self.timeout,
            |_| {},
            |rk, o, q| unsafe {
                let topics = ffi::rd_kafka_TopicCollection_of_topic_names(names.as_mut_ptr(), 1);
                ffi::rd_kafka_DescribeTopics(rk, topics, o, q);
                ffi::rd_kafka_TopicCollection_destroy(topics);
            },
            |event| unsafe {
                let mut n = 0;
                let topics = ffi::rd_kafka_DescribeTopics_result_topics(ffi::rd_kafka_event_DescribeTopics_result(event), &mut n);
                if n != 1 {
                    return Err(Error::new(code::INVALID_MSG, "unexpected reply"));
                }
                let topic = *topics;
                let error = ffi::rd_kafka_TopicDescription_error(topic);
                match if error.is_null() { 0 } else { ffi::error_code(error) } {
                    0 => {}
                    code::UNKNOWN_TOPIC_OR_PART => return Ok(None),
                    code => return Err(Error::new(code, ffi::string(ffi::rd_kafka_error_string(error)))),
                }
                let mut partitions = 0;
                ffi::rd_kafka_TopicDescription_partitions(topic, &mut partitions);
                let id = ffi::rd_kafka_TopicDescription_topic_id(topic);
                let id = Uuid::from_bits(ffi::rd_kafka_Uuid_most_significant_bits(id), ffi::rd_kafka_Uuid_least_significant_bits(id));
                Ok(Some(TopicFacts { id, partitions: partitions as i32 }))
            },
        )
    }

    fn configs(&self, kind: ffi::rd_kafka_ResourceType_t, resource: &str) -> Result<BTreeMap<String, String>, Error> {
        let name = c_string(resource)?;
        self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS,
            &format!("read the configuration of {resource}"),
            self.timeout,
            |_| {},
            |rk, o, q| unsafe {
                let mut config = ffi::rd_kafka_ConfigResource_new(kind, name.as_ptr());
                ffi::rd_kafka_DescribeConfigs(rk, &mut config, 1, o, q);
                ffi::rd_kafka_ConfigResource_destroy(config);
            },
            |event| unsafe {
                let mut n = 0;
                let resources = ffi::rd_kafka_DescribeConfigs_result_resources(ffi::rd_kafka_event_DescribeConfigs_result(event), &mut n);
                if n != 1 {
                    return Err(Error::new(code::INVALID_MSG, "unexpected reply"));
                }
                let code = ffi::config_resource_error(*resources);
                if code != 0 {
                    return Err(Error::new(code, ffi::string(ffi::rd_kafka_ConfigResource_error_string(*resources))));
                }
                let mut n = 0;
                let entries = ffi::rd_kafka_ConfigResource_configs(*resources, &mut n);
                let mut out = BTreeMap::new();
                for i in 0..n {
                    let entry = *entries.add(i);
                    let value = ffi::rd_kafka_ConfigEntry_value(entry);
                    if !value.is_null() {
                        out.insert(ffi::string(ffi::rd_kafka_ConfigEntry_name(entry)), ffi::string(value));
                    }
                }
                Ok(out)
            },
        )
    }

    pub fn topic_configs(&self, topic: &str) -> Result<BTreeMap<String, String>, Error> {
        self.configs(ffi::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TOPIC, topic)
    }

    /// The configuration of one live broker, taken as representative of all.
    pub fn broker_configs(&self) -> Result<BTreeMap<String, String>, Error> {
        let (_, broker) = self.cluster()?;
        self.configs(ffi::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_BROKER, &broker.to_string())
    }

    /// Creates a topic with the cluster's default replication. An existing topic is not an error.
    pub fn create_topic(&self, topic: &str, partitions: i32, configs: &[(&str, String)]) -> Result<(), Error> {
        let name = c_string(topic)?;
        let mut text = [0 as c_char; 256];
        // SAFETY: valid strings; the new topic is destroyed below.
        let new = unsafe { ffi::rd_kafka_NewTopic_new(name.as_ptr(), partitions, -1, text.as_mut_ptr(), text.len()) };
        if new.is_null() {
            // SAFETY: the library terminated the text.
            return Err(Error::new(-186, unsafe { ffi::string(text.as_ptr()) }));
        }
        for (key, value) in configs {
            let (key, value) = (c_string(key)?, c_string(value)?);
            // SAFETY: live topic; the strings are copied.
            unsafe { ffi::rd_kafka_NewTopic_set_config(new, key.as_ptr(), value.as_ptr()) };
        }
        self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_CREATETOPICS,
            &format!("create topic {topic}"),
            self.timeout,
            |_| {},
            |rk, o, q| unsafe {
                let mut topics = [new];
                ffi::rd_kafka_CreateTopics(rk, topics.as_mut_ptr(), 1, o, q);
                ffi::rd_kafka_NewTopic_destroy(new);
            },
            |event| unsafe {
                let mut n = 0;
                let topics = ffi::rd_kafka_CreateTopics_result_topics(ffi::rd_kafka_event_CreateTopics_result(event), &mut n);
                for i in 0..n {
                    let topic = *topics.add(i);
                    let code = ffi::topic_result_error(topic);
                    if code != 0 && code != code::TOPIC_ALREADY_EXISTS {
                        return Err(Error::new(code, ffi::string(ffi::rd_kafka_topic_result_error_string(topic))));
                    }
                }
                Ok(())
            },
        )
    }

    /// Everything a group has committed.
    pub fn group_offsets(&self, group: &str) -> Result<Vec<Element>, Error> {
        let name = c_string(group)?;
        self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS,
            &format!("read the offsets of group {group}"),
            self.timeout,
            |_| {},
            |rk, o, q| unsafe {
                let mut request = ffi::rd_kafka_ListConsumerGroupOffsets_new(name.as_ptr(), std::ptr::null());
                ffi::rd_kafka_ListConsumerGroupOffsets(rk, &mut request, 1, o, q);
                ffi::rd_kafka_ListConsumerGroupOffsets_destroy(request);
            },
            |event| unsafe {
                let mut n = 0;
                let result = ffi::rd_kafka_event_ListConsumerGroupOffsets_result(event);
                let groups = ffi::rd_kafka_ListConsumerGroupOffsets_result_groups(result, &mut n);
                if n != 1 {
                    return Err(Error::new(code::INVALID_MSG, "unexpected reply"));
                }
                let error = ffi::rd_kafka_group_result_error(*groups);
                if !error.is_null() {
                    return Err(Error::new(ffi::error_code(error), ffi::string(ffi::rd_kafka_error_string(error))));
                }
                let offsets = elements(ffi::rd_kafka_group_result_partitions(*groups));
                match offsets.iter().find(|e| e.error != 0) {
                    Some(e) => Err(Error::from_code(e.error)),
                    None => Ok(offsets.into_iter().filter(|e| e.offset.offset >= 0).collect()),
                }
            },
        )
    }

    /// Principals with an ALLOW grant to write to the topic, by any matching pattern.
    pub fn write_principals(&self, topic: &str) -> Result<Vec<String>, Error> {
        let name = c_string(topic)?;
        self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBEACLS,
            &format!("read the ACLs of {topic}"),
            self.timeout,
            |_| {},
            |rk, o, q| unsafe {
                let mut text = [0 as c_char; 256];
                let filter = ffi::rd_kafka_AclBindingFilter_new(
                    ffi::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TOPIC,
                    name.as_ptr(),
                    ffi::rd_kafka_ResourcePatternType_t::RD_KAFKA_RESOURCE_PATTERN_MATCH,
                    std::ptr::null(),
                    std::ptr::null(),
                    ffi::rd_kafka_AclOperation_t::RD_KAFKA_ACL_OPERATION_ANY,
                    ffi::rd_kafka_AclPermissionType_t::RD_KAFKA_ACL_PERMISSION_TYPE_ANY,
                    text.as_mut_ptr(),
                    text.len(),
                );
                assert!(!filter.is_null(), "a constant filter is valid");
                ffi::rd_kafka_DescribeAcls(rk, filter, o, q);
                ffi::rd_kafka_AclBinding_destroy(filter);
            },
            |event| unsafe {
                let mut n = 0;
                let acls = ffi::rd_kafka_DescribeAcls_result_acls(ffi::rd_kafka_event_DescribeAcls_result(event), &mut n);
                let mut out = Vec::new();
                for i in 0..n {
                    let acl = *acls.add(i);
                    // These enums are range-checked by the library when it parses the reply.
                    let allow = ffi::rd_kafka_AclBinding_permission_type(acl) as i32 == 3;
                    let operation = ffi::rd_kafka_AclBinding_operation(acl) as i32;
                    if allow && (operation == 2 || operation == 4) {
                        out.push(ffi::string(ffi::rd_kafka_AclBinding_principal(acl)));
                    }
                }
                out.sort();
                out.dedup();
                Ok(out)
            },
        )
    }

    /// Looks up one offset for each partition. The result is in the order asked.
    pub fn offsets(&self, topic: &str, partitions: &[i32], spec: Spec, timeout: Duration) -> Result<Vec<i64>, Error> {
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        let offset = match spec {
            Spec::Earliest => super::OFFSET_BEGINNING,
            Spec::HighWatermark | Spec::LastStable => -1,
            Spec::Timestamp(t) => t.max(0),
        };
        let list = super::tpl::Tpl::of(topic, partitions.iter().map(|p| super::Offset::new(*p, offset)))?;
        let level = match spec {
            Spec::HighWatermark => ffi::rd_kafka_IsolationLevel_t::RD_KAFKA_ISOLATION_LEVEL_READ_UNCOMMITTED,
            _ => ffi::rd_kafka_IsolationLevel_t::RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED,
        };
        let found: BTreeMap<i32, i64> = self.request(
            ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTOFFSETS,
            &format!("look up offsets of {topic}"),
            timeout,
            |o| unsafe {
                let error = ffi::rd_kafka_AdminOptions_set_isolation_level(o, level);
                debug_assert!(error.is_null());
            },
            |rk, o, q| unsafe { ffi::rd_kafka_ListOffsets(rk, list.0, o, q) },
            |event| unsafe {
                let mut n = 0;
                let infos = ffi::rd_kafka_ListOffsets_result_infos(ffi::rd_kafka_event_ListOffsets_result(event), &mut n);
                let mut out = BTreeMap::new();
                for i in 0..n {
                    let e = ffi::rd_kafka_ListOffsetsResultInfo_topic_partition(*infos.add(i));
                    let code = (&raw const (*e).err).cast::<i32>().read();
                    if code != 0 {
                        return Err(Error::from_code(code));
                    }
                    out.insert((*e).partition, (*e).offset);
                }
                Ok(out)
            },
        )?;
        let all: Option<Vec<i64>> = partitions.iter().map(|p| found.get(p).copied()).collect();
        all.ok_or_else(|| Error::new(code::UNKNOWN_TOPIC_OR_PART, format!("offsets of {topic}: a partition is missing from the reply")))
    }
}

