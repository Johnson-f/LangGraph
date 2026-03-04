use std::collections::{BTreeMap, BTreeSet};

use crate::langgraph_rs::core::{
    channels::Channel,
    scheduler::NodeScheduleSpec,
    types::{ChannelName, NodeName},
};

#[derive(Debug, Clone)]
pub struct GraphNodeSpec {
    pub name: NodeName,
    pub triggers: BTreeSet<ChannelName>,
}

impl GraphNodeSpec {
    pub fn new(name: impl Into<NodeName>) -> Self {
        Self {
            name: name.into(),
            triggers: BTreeSet::new(),
        }
    }

    pub fn with_triggers(mut self, triggers: impl IntoIterator<Item = ChannelName>) -> Self {
        self.triggers.extend(triggers);
        self
    }

    pub fn add_trigger(&mut self, trigger: impl Into<ChannelName>) {
        self.triggers.insert(trigger.into());
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphEdgeKind {
    Direct,
    Conditional { branch: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphEdgeSpec {
    pub from: NodeName,
    pub to: NodeName,
    pub channel: ChannelName,
    pub kind: GraphEdgeKind,
}

impl GraphEdgeSpec {
    pub fn direct(
        from: impl Into<NodeName>,
        to: impl Into<NodeName>,
        channel: impl Into<ChannelName>,
    ) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            channel: channel.into(),
            kind: GraphEdgeKind::Direct,
        }
    }

    pub fn conditional(
        from: impl Into<NodeName>,
        to: impl Into<NodeName>,
        channel: impl Into<ChannelName>,
        branch: impl Into<String>,
    ) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            channel: channel.into(),
            kind: GraphEdgeKind::Conditional {
                branch: branch.into(),
            },
        }
    }
}

#[derive(Debug, Clone)]
pub struct GraphDefinition {
    pub channels: BTreeMap<ChannelName, Box<dyn Channel>>,
    pub nodes: BTreeMap<NodeName, GraphNodeSpec>,
    pub edges: Vec<GraphEdgeSpec>,
}

impl GraphDefinition {
    pub fn to_scheduler_specs(&self) -> Vec<NodeScheduleSpec> {
        self.nodes
            .values()
            .map(|node| NodeScheduleSpec::new(node.name.clone(), node.triggers.iter().cloned()))
            .collect()
    }
}
