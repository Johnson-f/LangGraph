use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::langgraph_rs::core::{
    channels::Channel,
    types::{ChannelName, NodeName, SendPacket, TaskId},
};

use super::{CheckpointError, next_checkpoint_id, now_timestamp_string};

pub const CHECKPOINT_FORMAT_VERSION: u32 = 1;

pub const ERROR_WRITE_CHANNEL: &str = "__error__";
pub const SCHEDULED_WRITE_CHANNEL: &str = "__scheduled__";
pub const INTERRUPT_WRITE_CHANNEL: &str = "__interrupt__";
pub const RESUME_WRITE_CHANNEL: &str = "__resume__";
pub const DEFAULT_TASKS_CHANNEL: &str = "__pregel_tasks";

pub const EXCLUDED_METADATA_KEYS: &[&str] = &[
    "thread_id",
    "checkpoint_id",
    "checkpoint_ns",
    "checkpoint_map",
    "langgraph_step",
    "langgraph_node",
    "langgraph_triggers",
    "langgraph_path",
    "langgraph_checkpoint_ns",
];

pub type CheckpointId = String;
pub type ChannelVersions = BTreeMap<ChannelName, u64>;
pub type VersionsSeen = BTreeMap<NodeName, ChannelVersions>;
pub type CheckpointParents = BTreeMap<String, String>;
pub type MetadataMap = BTreeMap<String, Value>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointSource {
    Input,
    Loop,
    Update,
    Fork,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct CheckpointMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<CheckpointSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parents: CheckpointParents,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(flatten, default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: MetadataMap,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub v: u32,
    pub id: CheckpointId,
    pub ts: String,
    #[serde(default)]
    pub channel_values: BTreeMap<ChannelName, Value>,
    #[serde(default)]
    pub channel_versions: ChannelVersions,
    #[serde(default)]
    pub versions_seen: VersionsSeen,
    #[serde(default)]
    pub pending_sends: Vec<SendPacket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_channels: Option<Vec<ChannelName>>,
}

impl Checkpoint {
    pub fn new(id: impl Into<CheckpointId>, ts: impl Into<String>) -> Self {
        Self {
            v: CHECKPOINT_FORMAT_VERSION,
            id: id.into(),
            ts: ts.into(),
            channel_values: BTreeMap::new(),
            channel_versions: BTreeMap::new(),
            versions_seen: BTreeMap::new(),
            pending_sends: Vec::new(),
            updated_channels: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointConfig {
    pub thread_id: String,
    #[serde(default)]
    pub checkpoint_ns: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_id: Option<CheckpointId>,
}

impl CheckpointConfig {
    pub fn new(thread_id: impl Into<String>) -> Self {
        Self {
            thread_id: thread_id.into(),
            checkpoint_ns: String::new(),
            checkpoint_id: None,
        }
    }

    pub fn with_namespace(mut self, checkpoint_ns: impl Into<String>) -> Self {
        self.checkpoint_ns = checkpoint_ns.into();
        self
    }

    pub fn with_checkpoint_id(mut self, checkpoint_id: impl Into<CheckpointId>) -> Self {
        self.checkpoint_id = Some(checkpoint_id.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingWrite {
    pub task_id: TaskId,
    pub channel: ChannelName,
    pub value: Value,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub task_path: String,
}

impl PendingWrite {
    pub fn new(task_id: impl Into<TaskId>, channel: impl Into<ChannelName>, value: Value) -> Self {
        Self {
            task_id: task_id.into(),
            channel: channel.into(),
            value,
            task_path: String::new(),
        }
    }

    pub fn with_task_path(mut self, task_path: impl Into<String>) -> Self {
        self.task_path = task_path.into();
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckpointTuple {
    pub config: CheckpointConfig,
    pub checkpoint: Checkpoint,
    pub metadata: CheckpointMetadata,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_config: Option<CheckpointConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_writes: Option<Vec<PendingWrite>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct ListCheckpointsQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<CheckpointConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata_filter: MetadataMap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<CheckpointConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PruneStrategy {
    KeepLatest,
    Delete,
}

impl Default for PruneStrategy {
    fn default() -> Self {
        Self::KeepLatest
    }
}

pub fn empty_checkpoint() -> Checkpoint {
    Checkpoint {
        v: CHECKPOINT_FORMAT_VERSION,
        id: next_checkpoint_id(-2),
        ts: now_timestamp_string(),
        channel_values: BTreeMap::new(),
        channel_versions: BTreeMap::new(),
        versions_seen: BTreeMap::new(),
        pending_sends: Vec::new(),
        updated_channels: None,
    }
}

pub fn copy_checkpoint(checkpoint: &Checkpoint) -> Checkpoint {
    checkpoint.clone()
}

pub fn create_checkpoint(
    checkpoint: &Checkpoint,
    channels: Option<&BTreeMap<ChannelName, Box<dyn Channel>>>,
    step: i64,
    id: Option<CheckpointId>,
) -> Result<Checkpoint, CheckpointError> {
    let channel_values = match channels {
        None => checkpoint.channel_values.clone(),
        Some(channels) => {
            let mut values = BTreeMap::new();
            for (channel_name, channel) in channels {
                if !checkpoint.channel_versions.contains_key(channel_name) {
                    continue;
                }
                if let Some(value) = channel.checkpoint()? {
                    values.insert(channel_name.clone(), value);
                }
            }
            values
        }
    };

    Ok(Checkpoint {
        v: CHECKPOINT_FORMAT_VERSION,
        ts: now_timestamp_string(),
        id: id.unwrap_or_else(|| next_checkpoint_id(step)),
        channel_values,
        channel_versions: checkpoint.channel_versions.clone(),
        versions_seen: checkpoint.versions_seen.clone(),
        pending_sends: checkpoint.pending_sends.clone(),
        updated_channels: None,
    })
}

pub fn get_checkpoint_id(config: &CheckpointConfig) -> Option<&str> {
    config.checkpoint_id.as_deref()
}

pub fn get_serializable_checkpoint_metadata(metadata: &CheckpointMetadata) -> CheckpointMetadata {
    let mut normalized = metadata.clone();
    normalized.extra.remove("writes");
    normalized
}

pub fn is_excluded_metadata_key(key: &str) -> bool {
    EXCLUDED_METADATA_KEYS.contains(&key)
}

pub fn write_idx_for_channel(channel: &str, fallback_idx: usize) -> i32 {
    match channel {
        ERROR_WRITE_CHANNEL => -1,
        SCHEDULED_WRITE_CHANNEL => -2,
        INTERRUPT_WRITE_CHANNEL => -3,
        RESUME_WRITE_CHANNEL => -4,
        _ => i32::try_from(fallback_idx).unwrap_or(i32::MAX),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use crate::langgraph_rs::core::channels::{Channel, LastValue};

    use super::{
        CheckpointMetadata, create_checkpoint, empty_checkpoint,
        get_serializable_checkpoint_metadata, write_idx_for_channel,
    };

    #[test]
    fn write_index_reserves_special_channels() {
        assert_eq!(write_idx_for_channel("__error__", 2), -1);
        assert_eq!(write_idx_for_channel("__scheduled__", 2), -2);
        assert_eq!(write_idx_for_channel("__interrupt__", 2), -3);
        assert_eq!(write_idx_for_channel("__resume__", 2), -4);
        assert_eq!(write_idx_for_channel("messages", 2), 2);
    }

    #[test]
    fn empty_checkpoint_is_well_formed() {
        let checkpoint = empty_checkpoint();
        assert_eq!(checkpoint.v, 1);
        assert!(!checkpoint.id.is_empty());
        assert!(checkpoint.channel_values.is_empty());
        assert!(checkpoint.channel_versions.is_empty());
        assert!(checkpoint.versions_seen.is_empty());
    }

    #[test]
    fn create_checkpoint_only_snapshots_versioned_channels() {
        let mut previous = empty_checkpoint();
        previous.channel_versions.insert("messages".to_owned(), 1);

        let mut messages = LastValue::new("messages");
        messages.update(&[json!(["hello"])]).unwrap();

        let mut ephemeral = LastValue::new("ephemeral");
        ephemeral.update(&[json!("skip")]).unwrap();

        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("messages".to_owned(), Box::new(messages));
        channels.insert("ephemeral".to_owned(), Box::new(ephemeral));

        let next = create_checkpoint(&previous, Some(&channels), 0, None).unwrap();

        assert_eq!(next.channel_values.get("messages"), Some(&json!(["hello"])));
        assert!(!next.channel_values.contains_key("ephemeral"));
    }

    #[test]
    fn serializable_metadata_removes_writes() {
        let mut metadata = CheckpointMetadata::default();
        metadata.extra.insert("writes".to_owned(), json!({"x": 1}));
        metadata.extra.insert("run_type".to_owned(), json!("test"));

        let serializable = get_serializable_checkpoint_metadata(&metadata);

        assert!(!serializable.extra.contains_key("writes"));
        assert_eq!(serializable.extra.get("run_type"), Some(&json!("test")));
    }
}
