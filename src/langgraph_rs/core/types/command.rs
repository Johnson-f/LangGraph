use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{ChannelWrite, NodeName};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CommandGraph {
    #[default]
    Current,
    Parent,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SendPacket {
    pub node: NodeName,
    pub arg: Value,
}

impl SendPacket {
    pub fn new(node: impl Into<NodeName>, arg: Value) -> Self {
        Self {
            node: node.into(),
            arg,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "value")]
pub enum GotoTarget {
    Node(NodeName),
    Send(SendPacket),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CommandUpdate {
    Root(Value),
    Object(Map<String, Value>),
    Tuples(Vec<ChannelWrite>),
}

impl CommandUpdate {
    pub fn into_writes(self) -> Vec<ChannelWrite> {
        match self {
            Self::Root(value) => vec![ChannelWrite::new("__root__", value)],
            Self::Object(map) => map
                .into_iter()
                .map(|(channel, value)| ChannelWrite::new(channel, value))
                .collect(),
            Self::Tuples(writes) => writes,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Command {
    #[serde(default)]
    pub graph: CommandGraph,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<CommandUpdate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub goto: Vec<GotoTarget>,
}

impl Command {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn to_parent(mut self) -> Self {
        self.graph = CommandGraph::Parent;
        self
    }

    pub fn with_update(mut self, update: CommandUpdate) -> Self {
        self.update = Some(update);
        self
    }

    pub fn with_resume(mut self, resume: Value) -> Self {
        self.resume = Some(resume);
        self
    }

    pub fn with_goto(mut self, goto: GotoTarget) -> Self {
        self.goto.push(goto);
        self
    }

    pub fn update_as_writes(&self) -> Vec<ChannelWrite> {
        self.update
            .clone()
            .map(CommandUpdate::into_writes)
            .unwrap_or_default()
    }
}
