//! The framework-owned request ID child of the persisted root.

use prost_types::Timestamp;
use temporal_common::error::ServiceError;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::serialization::Stored;
use temporal_proto::temporal::server::api::persistence::v1::{ChasmNodeMetadata, ChasmRequestIDs};

use super::*;
use crate::request_ids::{self, NODE_NAME};

fn internal(error: impl ToString) -> ServiceError {
    ServiceError::internal(error.to_string())
}

impl NodesSnapshot {
    fn request_ids(&self) -> Result<Stored<ChasmRequestIDs>, ServiceError> {
        let Some(node) = self.nodes.get(NODE_NAME) else {
            return Ok(Stored::default());
        };
        let attrs = node.metadata.as_ref().and_then(|m| m.attributes.as_ref());
        if !matches!(attrs, Some(Attributes::DataAttributes(_))) {
            return Err(internal(format!("node {NODE_NAME} is not a data node")));
        }
        let Some(data) = node.data.as_ref().filter(|d| !d.data.is_empty()) else {
            return Ok(Stored::default());
        };
        let blob = DataBlob::try_from(data.clone()).map_err(internal)?;
        Stored::from_blob(&blob).map_err(internal)
    }

    pub fn has_request_id(
        &self,
        id: &str,
        now: Timestamp,
        max_age_ns: i64,
    ) -> Result<bool, ServiceError> {
        let ids = self.request_ids()?;
        Ok(request_ids::has(&ids, id, now, max_age_ns))
    }

    /// Commit only the reserved child at the supplied transaction transition.
    /// Return the persistence delta. Failed decoding, deduplication or encoding leaves the tree intact.
    pub fn attach_request_id(
        &mut self,
        id: String,
        now: Timestamp,
        max_count: i64,
        max_age_ns: i64,
        transition: VersionedTransition,
    ) -> Result<NodesMutation, ServiceError> {
        let mut ids = self.request_ids()?;
        request_ids::attach(&mut ids, id, now, max_count, max_age_ns)?;
        let data = ids.to_blob().map_err(internal)?;
        let node = self.nodes.entry(NODE_NAME.into()).or_default();
        let metadata = node.metadata.get_or_insert_with(|| ChasmNodeMetadata {
            initial_versioned_transition: Some(transition),
            attributes: Some(Attributes::DataAttributes(Default::default())),
            ..Default::default()
        });
        metadata.last_update_versioned_transition = Some(transition);
        node.data = Some(data.into());
        Ok(NodesMutation {
            updated: BTreeMap::from([(NODE_NAME.to_owned(), node.clone())]),
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    #[ignore = "requires Go tree from evals/chasm"]
    fn go_request_node() {
        let path = std::env::var("CHASM_IDS").unwrap() + ".request-node";
        let node = ChasmNode::decode(std::fs::read(path).unwrap().as_slice()).unwrap();
        let metadata = node.metadata.as_ref().unwrap();
        let mut transition = metadata.initial_versioned_transition.unwrap();
        let now = Timestamp {
            seconds: 10,
            nanos: 123,
        };
        let mut tree = NodesSnapshot::default();
        assert!(!tree.has_request_id("one", now, 0).unwrap());
        assert!(tree.nodes.is_empty());
        let delta = tree
            .attach_request_id("one".into(), now, 0, 0, transition)
            .unwrap();
        assert_eq!(delta.updated[NODE_NAME], node);
        let mut loaded = NodesSnapshot {
            nodes: delta.updated,
        };
        assert!(loaded.has_request_id("one", now, 0).unwrap());
        transition.transition_count += 1;
        assert!(
            loaded
                .attach_request_id("one".into(), now, 0, 0, transition)
                .is_err()
        );
        assert_eq!(tree, loaded);
        loaded
            .attach_request_id("two".into(), now, 0, 0, transition)
            .unwrap();
        let changed = loaded.nodes[NODE_NAME].metadata.as_ref().unwrap();
        assert_eq!(
            changed.initial_versioned_transition,
            metadata.initial_versioned_transition
        );
        assert_eq!(changed.last_update_versioned_transition, Some(transition));
    }
}
