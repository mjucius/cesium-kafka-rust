//! The identity blob carried in the ingest group's offset metadata. It binds committed offsets to
//! one cluster and one source topic id, so a recreated topic is detected instead of relayed from.
//! Byte-compatible with the Java implementation.

use crate::util::{B64, Uuid};
use base64::Engine;

const VERSION: u8 = 1;
const FLAG_CLUSTER_ID_IS_UUID: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub cluster_id: String,
    pub source_topic_id: Uuid,
}

impl Identity {
    pub fn encode(&self) -> String {
        let mut b = vec![VERSION, 0];
        b.extend(self.source_topic_id.0);
        if let Some(id) = Uuid::parse_canonical(&self.cluster_id) {
            b[1] = FLAG_CLUSTER_ID_IS_UUID;
            b.extend(id.0);
        } else {
            let raw = &self.cluster_id.as_bytes()[..self.cluster_id.len().min(255)];
            b.push(raw.len() as u8);
            b.extend(raw);
        }
        B64.encode(b)
    }

    pub fn decode(text: &str) -> Result<Self, String> {
        let raw = B64.decode(text).map_err(|e| format!("identity blob is not valid Base64: {e}"))?;
        if raw.len() < 18 {
            return Err(format!("identity blob truncated: {} bytes", raw.len()));
        }
        if raw[0] != VERSION {
            return Err(format!(
                "unknown identity blob version {}; the offsets may have been written by a newer cesium",
                raw[0]
            ));
        }
        let source_topic_id = Uuid(raw[2..18].try_into().expect("length checked"));
        let rest = &raw[18..];
        let cluster_id = if raw[1] & FLAG_CLUSTER_ID_IS_UUID != 0 {
            Uuid(rest.try_into().map_err(|_| "identity blob cluster id is not 16 bytes".to_string())?).to_string()
        } else {
            match rest.split_first() {
                Some((len, name)) if usize::from(*len) == name.len() => {
                    String::from_utf8(name.to_vec()).map_err(|_| "identity blob cluster id is not UTF-8".to_string())?
                }
                _ => return Err("identity blob cluster id section malformed".into()),
            }
        };
        Ok(Identity { cluster_id, source_topic_id })
    }

    pub fn describe_mismatch(&self, live: &Identity) -> String {
        let mut parts = Vec::new();
        if self.cluster_id != live.cluster_id {
            parts.push(format!(
                "cluster id changed: recorded '{}' but the connected cluster is '{}'",
                self.cluster_id, live.cluster_id
            ));
        }
        if self.source_topic_id != live.source_topic_id {
            parts.push(format!(
                "source topic id changed: recorded {} but the live topic is {}, so the source topic was recreated under the same name",
                self.source_topic_id, live.source_topic_id
            ));
        }
        parts.push("cesium never delivers from a topic with a different identity: reset the tracker or accept the loss explicitly".into());
        parts.join("; ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_both_cluster_id_forms() {
        for cluster in ["AAAAAAAAAAEAAAAAAAAAAg", "my-cluster", ""] {
            let id = Identity { cluster_id: cluster.into(), source_topic_id: Uuid::from_bits(7, -9) };
            assert_eq!(Identity::decode(&id.encode()).unwrap(), id);
        }
    }

    #[test]
    fn rejects_bad_blobs() {
        for bad in ["", "!!", "AQ", &B64.encode([2u8; 40]), &B64.encode([[1u8, 1].as_slice(), &[0; 20]].concat())] {
            assert!(Identity::decode(bad).is_err(), "{bad}");
        }
    }
}
