use std::collections::{BTreeMap, BTreeSet};

use serde_json::to_value;

use crate::langgraph_rs::core::types::{
    ChannelName, ChannelWrite, NodeExecutionResult, NodeName, SendPacket, TaskDescriptor,
    TaskPathStr,
};

use super::SchedulerError;

pub const DEFAULT_TASKS_CHANNEL: &str = "__pregel_tasks";

pub type ChannelVersions = BTreeMap<ChannelName, u64>;
pub type VersionsSeen = BTreeMap<NodeName, ChannelVersions>;
pub type TriggerToNodes = BTreeMap<ChannelName, BTreeSet<NodeName>>;

#[derive(Debug, Clone, Default)]
pub struct SchedulerCheckpoint {
    pub channel_versions: ChannelVersions,
    pub versions_seen: VersionsSeen,
    pub updated_channels: BTreeSet<ChannelName>,
}

impl SchedulerCheckpoint {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn next_version(&self) -> u64 {
        self.channel_versions
            .values()
            .copied()
            .max()
            .map_or(1, |current| current.saturating_add(1))
    }
}

#[derive(Debug, Clone)]
pub struct NodeScheduleSpec {
    pub name: NodeName,
    pub triggers: Vec<ChannelName>,
}

impl NodeScheduleSpec {
    pub fn new(name: impl Into<NodeName>, triggers: impl IntoIterator<Item = ChannelName>) -> Self {
        Self {
            name: name.into(),
            triggers: triggers.into_iter().collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TaskWrites {
    pub task: TaskDescriptor,
    pub triggers: Vec<ChannelName>,
    pub writes: Vec<ChannelWrite>,
}

impl TaskWrites {
    pub fn new(
        task: TaskDescriptor,
        triggers: impl IntoIterator<Item = ChannelName>,
        writes: impl IntoIterator<Item = ChannelWrite>,
    ) -> Self {
        Self {
            task,
            triggers: triggers.into_iter().collect(),
            writes: writes.into_iter().collect(),
        }
    }

    pub fn from_execution_result(
        task: TaskDescriptor,
        triggers: impl IntoIterator<Item = ChannelName>,
        mut result: NodeExecutionResult,
        tasks_channel: Option<&str>,
    ) -> Result<Self, SchedulerError> {
        let tasks_channel = tasks_channel.unwrap_or(DEFAULT_TASKS_CHANNEL);

        for send in result.sends.drain(..) {
            let send_value =
                serialize_send(&send).map_err(|message| SchedulerError::SendSerialization {
                    task_id: task.id.clone(),
                    message,
                })?;
            result
                .writes
                .push(ChannelWrite::new(tasks_channel, send_value));
        }

        if let Some(return_value) = result.return_value {
            result
                .writes
                .push(ChannelWrite::new("__return__", return_value));
        }

        Ok(Self {
            task,
            triggers: triggers.into_iter().collect(),
            writes: result.writes,
        })
    }

    pub fn deterministic_sort_key(&self) -> String {
        format!(
            "{}:{}:{}",
            self.task.path.to_path_string(),
            self.task.name,
            self.task.id
        )
    }
}

fn serialize_send(send: &SendPacket) -> Result<serde_json::Value, String> {
    to_value(send).map_err(|err| err.to_string())
}
