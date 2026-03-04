use std::collections::{BTreeMap, BTreeSet};

use crate::langgraph_rs::core::{
    channels::Channel,
    types::{ChannelName, NodeName, TaskDescriptor, TaskPathPart},
};

use super::{ChannelVersions, NodeScheduleSpec, SchedulerCheckpoint, TriggerToNodes, VersionsSeen};

pub fn build_trigger_to_nodes(specs: &[NodeScheduleSpec]) -> TriggerToNodes {
    let mut mapping: TriggerToNodes = BTreeMap::new();

    for spec in specs {
        for trigger in &spec.triggers {
            mapping
                .entry(trigger.clone())
                .or_default()
                .insert(spec.name.clone());
        }
    }

    mapping
}

pub fn is_node_triggered(
    node: &NodeScheduleSpec,
    channels: &BTreeMap<ChannelName, Box<dyn Channel>>,
    channel_versions: &ChannelVersions,
    versions_seen: Option<&VersionsSeen>,
) -> bool {
    match versions_seen.and_then(|seen| seen.get(&node.name)) {
        None => node.triggers.iter().any(|trigger| {
            channels
                .get(trigger)
                .is_some_and(|channel| channel.is_available())
        }),
        Some(seen_versions) => node.triggers.iter().any(|trigger| {
            let Some(channel) = channels.get(trigger) else {
                return false;
            };
            if !channel.is_available() {
                return false;
            }

            let current = channel_versions.get(trigger).copied().unwrap_or_default();
            let seen = seen_versions.get(trigger).copied().unwrap_or_default();
            current > seen
        }),
    }
}

pub fn plan_next_tasks(
    checkpoint: &SchedulerCheckpoint,
    channels: &BTreeMap<ChannelName, Box<dyn Channel>>,
    specs: &[NodeScheduleSpec],
    trigger_to_nodes: Option<&TriggerToNodes>,
    updated_channels: Option<&BTreeSet<ChannelName>>,
    step: u64,
) -> Vec<TaskDescriptor> {
    let spec_by_name: BTreeMap<NodeName, &NodeScheduleSpec> =
        specs.iter().map(|spec| (spec.name.clone(), spec)).collect();

    let candidate_nodes: BTreeSet<NodeName> =
        if let (Some(mapping), Some(updated)) = (trigger_to_nodes, updated_channels) {
            let mut nodes = BTreeSet::new();
            for channel in updated {
                if let Some(triggered) = mapping.get(channel) {
                    nodes.extend(triggered.iter().cloned());
                }
            }
            nodes
        } else if checkpoint.channel_versions.is_empty() {
            BTreeSet::new()
        } else {
            spec_by_name.keys().cloned().collect()
        };

    let mut planned = Vec::new();

    for name in candidate_nodes {
        let Some(spec) = spec_by_name.get(&name) else {
            continue;
        };

        if !is_node_triggered(
            spec,
            channels,
            &checkpoint.channel_versions,
            Some(&checkpoint.versions_seen),
        ) {
            continue;
        }

        let triggers = sorted_triggers(spec);
        let task_id = format!("pull:{step}:{}:{}", spec.name, triggers.join("|"));
        let path = vec![
            TaskPathPart::Name("pull".to_owned()),
            TaskPathPart::Name(spec.name.clone()),
            TaskPathPart::Index(step),
        ];

        planned.push(TaskDescriptor::new(task_id, spec.name.clone(), path));
    }

    planned
}

fn sorted_triggers(spec: &NodeScheduleSpec) -> Vec<String> {
    let mut triggers = spec.triggers.clone();
    triggers.sort();
    triggers
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use serde_json::json;

    use crate::langgraph_rs::core::{
        channels::{Channel, LastValue},
        types::ChannelName,
    };

    use super::{NodeScheduleSpec, SchedulerCheckpoint, build_trigger_to_nodes, plan_next_tasks};

    #[test]
    fn build_trigger_map_is_deterministic() {
        let specs = vec![
            NodeScheduleSpec::new("n1", vec!["a".to_owned(), "b".to_owned()]),
            NodeScheduleSpec::new("n2", vec!["b".to_owned()]),
        ];

        let trigger_to_nodes = build_trigger_to_nodes(&specs);

        let b_nodes = trigger_to_nodes.get("b").unwrap();
        let collected = b_nodes.iter().cloned().collect::<Vec<_>>();
        assert_eq!(collected, vec!["n1".to_owned(), "n2".to_owned()]);
    }

    #[test]
    fn plans_task_when_trigger_channel_version_advanced() {
        let mut checkpoint = SchedulerCheckpoint::new();
        checkpoint.channel_versions.insert("a".to_owned(), 2);
        checkpoint
            .versions_seen
            .insert("n1".to_owned(), BTreeMap::from([("a".to_owned(), 1)]));

        let mut channel = LastValue::new("a");
        channel.update(&[json!("x")]).unwrap();

        let mut channels: BTreeMap<ChannelName, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("a".to_owned(), Box::new(channel));

        let specs = vec![NodeScheduleSpec::new("n1", vec!["a".to_owned()])];
        let trigger_to_nodes = build_trigger_to_nodes(&specs);

        let tasks = plan_next_tasks(
            &checkpoint,
            &channels,
            &specs,
            Some(&trigger_to_nodes),
            Some(&BTreeSet::from(["a".to_owned()])),
            3,
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].name, "n1");
        assert!(tasks[0].id.starts_with("pull:3:n1:"));
    }
}
