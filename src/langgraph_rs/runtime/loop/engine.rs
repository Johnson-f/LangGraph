use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use crate::langgraph_rs::{
    cache::base::Cache,
    checkpoint::base::{
        Checkpoint, CheckpointConfig, CheckpointMetadata, CheckpointSaver, CheckpointSource,
        RESUME_WRITE_CHANNEL, empty_checkpoint,
    },
    core::{
        channels::Channel,
        scheduler::{
            NodeScheduleSpec, SchedulerCheckpoint, TaskWrites, TriggerToNodes, apply_writes,
            build_trigger_to_nodes, plan_next_tasks,
        },
        types::{ChannelName, ChannelWrite, TaskDescriptor, TaskPathStr},
    },
    runtime::{
        interrupts::interrupted_nodes,
        runner::{RunnerConfig, TaskExecutionRequest, TaskRunner},
        streaming::{RuntimeEvent, RuntimeStream},
    },
};

use super::{LoopConfig, LoopError, LoopNodeRunner, LoopRunSummary, LoopStatus, LoopTaskReport};

#[derive(Debug, Clone)]
pub struct LoopEngine {
    channel_specs: BTreeMap<ChannelName, Box<dyn Channel>>,
    node_specs: Vec<NodeScheduleSpec>,
    trigger_to_nodes: TriggerToNodes,
}

impl LoopEngine {
    pub fn new(
        channel_specs: BTreeMap<ChannelName, Box<dyn Channel>>,
        node_specs: Vec<NodeScheduleSpec>,
    ) -> Self {
        let trigger_to_nodes = build_trigger_to_nodes(&node_specs);
        Self {
            channel_specs,
            node_specs,
            trigger_to_nodes,
        }
    }

    pub fn run(
        &self,
        runner: &dyn LoopNodeRunner,
        saver: Option<&dyn CheckpointSaver>,
        config: LoopConfig,
        input_writes: Vec<ChannelWrite>,
    ) -> Result<LoopRunSummary, LoopError> {
        self.run_with_stream_and_cache(runner, saver, config, input_writes, None, None)
    }

    pub fn run_with_stream(
        &self,
        runner: &dyn LoopNodeRunner,
        saver: Option<&dyn CheckpointSaver>,
        config: LoopConfig,
        input_writes: Vec<ChannelWrite>,
        stream: Option<&dyn RuntimeStream>,
    ) -> Result<LoopRunSummary, LoopError> {
        self.run_with_stream_and_cache(runner, saver, config, input_writes, stream, None)
    }

    pub fn run_with_stream_and_cache(
        &self,
        runner: &dyn LoopNodeRunner,
        saver: Option<&dyn CheckpointSaver>,
        config: LoopConfig,
        input_writes: Vec<ChannelWrite>,
        stream: Option<&dyn RuntimeStream>,
        cache: Option<&dyn Cache>,
    ) -> Result<LoopRunSummary, LoopError> {
        let (mut checkpoint_config, mut checkpoint, mut metadata) =
            load_checkpoint(saver, &config.checkpoint_config)?;

        let mut channels = restore_channels(&self.channel_specs, &checkpoint)?;
        let mut scheduler_checkpoint = SchedulerCheckpoint {
            channel_versions: checkpoint.channel_versions.clone(),
            versions_seen: checkpoint.versions_seen.clone(),
            updated_channels: checkpoint
                .updated_channels
                .clone()
                .unwrap_or_default()
                .into_iter()
                .collect(),
        };
        let spec_by_name: BTreeMap<String, &NodeScheduleSpec> = self
            .node_specs
            .iter()
            .map(|spec| (spec.name.clone(), spec))
            .collect();
        let task_runner = TaskRunner::new(
            runner,
            RunnerConfig::new().with_retry_limit(config.retry_limit),
        )
        .with_stream(stream)
        .with_cache(cache);

        let mut step = metadata.step.unwrap_or(-1).max(-1) + 1;
        let mut steps_executed: u64 = 0;
        let mut tasks_executed: usize = 0;
        let mut reports = Vec::<LoopTaskReport>::new();

        if !input_writes.is_empty() {
            let input_write_count = input_writes.len();
            let resume_count = input_writes
                .iter()
                .filter(|write| write.channel == RESUME_WRITE_CHANNEL)
                .count();
            let input_task = TaskWrites::new(
                TaskDescriptor::new(
                    format!("input:{step}"),
                    "__input__",
                    vec![crate::langgraph_rs::core::types::TaskPathPart::Name(
                        "input".to_owned(),
                    )],
                ),
                Vec::<String>::new(),
                input_writes,
            );

            if resume_count > 0 {
                emit(
                    stream,
                    RuntimeEvent::ResumeApplied {
                        step: step as u64,
                        resumes: resume_count,
                    },
                );
            }
            let summary = apply_writes(
                &mut scheduler_checkpoint,
                &mut channels,
                &[input_task],
                &self.trigger_to_nodes,
            )?;

            sync_checkpoint_from_scheduler(
                &mut checkpoint,
                &scheduler_checkpoint,
                &summary.updated_channels,
            );
            emit(
                stream,
                RuntimeEvent::InputApplied {
                    step: step as u64,
                    writes: input_write_count,
                    updated_channels: summary.updated_channels.iter().cloned().collect(),
                },
            );

            checkpoint = crate::langgraph_rs::checkpoint::base::create_checkpoint(
                &checkpoint,
                Some(&channels),
                step,
                None,
            )?;

            if let Some(saver) = saver {
                let mut input_metadata = CheckpointMetadata::default();
                input_metadata.source = Some(CheckpointSource::Input);
                input_metadata.step = Some(step);
                input_metadata.parents = parent_map(&checkpoint_config);
                let new_versions = checkpoint.channel_versions.clone();
                checkpoint_config = saver.put(
                    &checkpoint_config,
                    checkpoint.clone(),
                    input_metadata,
                    new_versions,
                )?;
                emit(
                    stream,
                    RuntimeEvent::CheckpointSaved {
                        step: step as u64,
                        checkpoint_id: checkpoint.id.clone(),
                        source: "input".to_owned(),
                    },
                );
            }

            step += 1;
        }

        let mut previous_versions = checkpoint.channel_versions.clone();
        let mut updated_channels = if scheduler_checkpoint.updated_channels.is_empty() {
            None
        } else {
            Some(scheduler_checkpoint.updated_channels.clone())
        };

        let status = loop {
            if steps_executed >= config.recursion_limit {
                break LoopStatus::OutOfSteps;
            }

            let planned = plan_next_tasks(
                &scheduler_checkpoint,
                &channels,
                &self.node_specs,
                Some(&self.trigger_to_nodes),
                updated_channels.as_ref(),
                step as u64,
            );
            if planned.is_empty() {
                break LoopStatus::Done;
            }

            let planned_task_ids = planned
                .iter()
                .map(|task| task.id.clone())
                .collect::<Vec<_>>();
            let interrupt_before_nodes = interrupted_nodes(&planned, &config.interrupt_before);
            if !interrupt_before_nodes.is_empty() {
                emit(
                    stream,
                    RuntimeEvent::InterruptBefore {
                        step: step as u64,
                        task_ids: planned_task_ids.clone(),
                        nodes: interrupt_before_nodes,
                    },
                );
                break LoopStatus::InterruptedBefore;
            }
            let interrupt_after_nodes = interrupted_nodes(&planned, &config.interrupt_after);

            emit(
                stream,
                RuntimeEvent::StepStarted {
                    step: step as u64,
                    planned_tasks: planned_task_ids.clone(),
                },
            );

            let mut task_writes = Vec::<TaskWrites>::with_capacity(planned.len());
            for task in planned {
                let spec =
                    spec_by_name
                        .get(&task.name)
                        .ok_or_else(|| LoopError::MissingNodeSpec {
                            node: task.name.clone(),
                        })?;

                let input = build_task_input(spec, &channels);
                let executed = task_runner.execute(TaskExecutionRequest {
                    task: task.clone(),
                    input,
                    step: step as u64,
                    recursion_limit: config.recursion_limit,
                })?;
                let task_for_report = executed.task.clone();
                let writes = TaskWrites::from_execution_result(
                    executed.task,
                    spec.triggers.clone(),
                    executed.output,
                    Some(&config.tasks_channel),
                )?;

                tasks_executed = tasks_executed.saturating_add(1);
                reports.push(LoopTaskReport {
                    step: step as u64,
                    task: task_for_report,
                    attempts: executed.attempts,
                    writes: writes.writes.clone(),
                });
                task_writes.push(writes);
            }

            let summary = apply_writes(
                &mut scheduler_checkpoint,
                &mut channels,
                &task_writes,
                &self.trigger_to_nodes,
            )?;
            updated_channels = Some(summary.updated_channels.clone());
            emit(
                stream,
                RuntimeEvent::WritesApplied {
                    step: step as u64,
                    updated_channels: summary.updated_channels.iter().cloned().collect(),
                },
            );

            sync_checkpoint_from_scheduler(
                &mut checkpoint,
                &scheduler_checkpoint,
                &summary.updated_channels,
            );
            checkpoint = crate::langgraph_rs::checkpoint::base::create_checkpoint(
                &checkpoint,
                Some(&channels),
                step,
                None,
            )?;

            let new_versions =
                compute_new_versions(&previous_versions, &checkpoint.channel_versions);
            previous_versions = checkpoint.channel_versions.clone();

            if let Some(saver) = saver {
                let mut loop_metadata = CheckpointMetadata::default();
                loop_metadata.source = Some(CheckpointSource::Loop);
                loop_metadata.step = Some(step);
                loop_metadata.parents = parent_map(&checkpoint_config);

                checkpoint_config = saver.put(
                    &checkpoint_config,
                    checkpoint.clone(),
                    loop_metadata,
                    new_versions,
                )?;
                emit(
                    stream,
                    RuntimeEvent::CheckpointSaved {
                        step: step as u64,
                        checkpoint_id: checkpoint.id.clone(),
                        source: "loop".to_owned(),
                    },
                );

                for report in reports.iter().filter(|report| report.step == step as u64) {
                    if report.writes.is_empty() {
                        continue;
                    }
                    let writes = report
                        .writes
                        .iter()
                        .map(|write| (write.channel.clone(), write.value.clone()))
                        .collect::<Vec<_>>();
                    saver.put_writes(
                        &checkpoint_config,
                        &writes,
                        &report.task.id,
                        &report.task.path.to_path_string(),
                    )?;
                }
            }

            steps_executed = steps_executed.saturating_add(1);
            if !interrupt_after_nodes.is_empty() {
                emit(
                    stream,
                    RuntimeEvent::InterruptAfter {
                        step: step as u64,
                        task_ids: planned_task_ids,
                        nodes: interrupt_after_nodes,
                    },
                );
                break LoopStatus::InterruptedAfter;
            }
            step += 1;
            metadata.step = Some(step);
        };

        let updated_channels = checkpoint
            .updated_channels
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect::<BTreeSet<_>>();
        emit(
            stream,
            RuntimeEvent::LoopFinished {
                status: loop_status(status).to_owned(),
                steps_executed,
                tasks_executed,
            },
        );

        Ok(LoopRunSummary {
            status,
            steps_executed,
            tasks_executed,
            checkpoint,
            checkpoint_config,
            updated_channels,
            task_reports: reports,
        })
    }
}

fn emit(stream: Option<&dyn RuntimeStream>, event: RuntimeEvent) {
    if let Some(stream) = stream {
        stream.emit(event.into_stream_event());
    }
}

fn loop_status(status: LoopStatus) -> &'static str {
    match status {
        LoopStatus::Done => "done",
        LoopStatus::OutOfSteps => "out_of_steps",
        LoopStatus::InterruptedBefore => "interrupted_before",
        LoopStatus::InterruptedAfter => "interrupted_after",
    }
}

fn load_checkpoint(
    saver: Option<&dyn CheckpointSaver>,
    config: &CheckpointConfig,
) -> Result<(CheckpointConfig, Checkpoint, CheckpointMetadata), LoopError> {
    if let Some(saver) = saver {
        if let Some(saved) = saver.get_tuple(config)? {
            return Ok((saved.config, saved.checkpoint, saved.metadata));
        }
    }

    let mut metadata = CheckpointMetadata::default();
    metadata.step = Some(-1);
    Ok((config.clone(), empty_checkpoint(), metadata))
}

fn restore_channels(
    channel_specs: &BTreeMap<ChannelName, Box<dyn Channel>>,
    checkpoint: &Checkpoint,
) -> Result<BTreeMap<ChannelName, Box<dyn Channel>>, LoopError> {
    let mut channels = BTreeMap::new();
    for (channel_name, channel_spec) in channel_specs {
        let checkpoint_value = checkpoint.channel_values.get(channel_name);
        let mut restored = channel_spec.from_checkpoint(checkpoint_value)?;
        restored.set_key(channel_name.clone());
        channels.insert(channel_name.clone(), restored);
    }
    Ok(channels)
}

fn build_task_input(
    spec: &NodeScheduleSpec,
    channels: &BTreeMap<ChannelName, Box<dyn Channel>>,
) -> Value {
    let mut payload = Map::new();
    for trigger in &spec.triggers {
        if let Some(channel) = channels.get(trigger) {
            if let Ok(value) = channel.get() {
                payload.insert(trigger.clone(), value);
            }
        }
    }
    Value::Object(payload)
}

fn sync_checkpoint_from_scheduler(
    checkpoint: &mut Checkpoint,
    scheduler_checkpoint: &SchedulerCheckpoint,
    updated_channels: &BTreeSet<ChannelName>,
) {
    checkpoint.channel_versions = scheduler_checkpoint.channel_versions.clone();
    checkpoint.versions_seen = scheduler_checkpoint.versions_seen.clone();
    checkpoint.updated_channels = Some(updated_channels.iter().cloned().collect());
}

fn compute_new_versions(
    previous: &BTreeMap<ChannelName, u64>,
    current: &BTreeMap<ChannelName, u64>,
) -> BTreeMap<ChannelName, u64> {
    current
        .iter()
        .filter_map(|(channel_name, version)| match previous.get(channel_name) {
            Some(previous_version) if previous_version == version => None,
            _ => Some((channel_name.clone(), *version)),
        })
        .collect()
}

fn parent_map(config: &CheckpointConfig) -> BTreeMap<String, String> {
    let mut parents = BTreeMap::new();
    if let Some(checkpoint_id) = &config.checkpoint_id {
        parents.insert(config.checkpoint_ns.clone(), checkpoint_id.clone());
    }
    parents
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU32, Ordering};

    use serde_json::{Value, json};

    use crate::langgraph_rs::{
        checkpoint::{base::CheckpointSaver, memory::InMemorySaver},
        core::{
            channels::{Channel, LastValue},
            scheduler::NodeScheduleSpec,
            types::{
                ChannelWrite, ExecutionContext, NodeExecutionError, NodeExecutionErrorKind,
                NodeExecutionResult,
            },
        },
        runtime::{
            interrupts::InterruptSelector,
            r#loop::{LoopConfig, LoopEngine, LoopNodeRunner, LoopStatus},
            streaming::StreamCollector,
        },
    };

    struct EchoRunner;

    impl LoopNodeRunner for EchoRunner {
        fn execute(
            &self,
            _node_name: &str,
            input: Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            let value = input
                .get("input")
                .cloned()
                .ok_or_else(|| NodeExecutionError::fatal("missing input channel"))?;
            Ok(NodeExecutionResult::default().with_write(ChannelWrite::new("output", value)))
        }
    }

    struct TickRunner;

    impl LoopNodeRunner for TickRunner {
        fn execute(
            &self,
            _node_name: &str,
            _input: Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            Ok(NodeExecutionResult::default().with_write(ChannelWrite::new("tick", json!("next"))))
        }
    }

    struct FailingRunner;

    impl LoopNodeRunner for FailingRunner {
        fn execute(
            &self,
            _node_name: &str,
            _input: Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            Err(NodeExecutionError {
                kind: NodeExecutionErrorKind::Fatal,
                message: "boom".to_owned(),
            })
        }
    }

    struct FlakyRunner {
        calls: AtomicU32,
    }

    impl FlakyRunner {
        fn new() -> Self {
            Self {
                calls: AtomicU32::new(0),
            }
        }
    }

    impl LoopNodeRunner for FlakyRunner {
        fn execute(
            &self,
            _node_name: &str,
            input: Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                return Err(NodeExecutionError {
                    kind: NodeExecutionErrorKind::Retryable,
                    message: "transient".to_owned(),
                });
            }
            let value = input
                .get("input")
                .cloned()
                .ok_or_else(|| NodeExecutionError::fatal("missing input channel"))?;
            Ok(NodeExecutionResult::default().with_write(ChannelWrite::new("output", value)))
        }
    }

    #[test]
    fn executes_single_superstep_and_persists_checkpoint() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));
        channels.insert("output".to_owned(), Box::new(LastValue::new("output")));

        let node_specs = vec![NodeScheduleSpec::new("echo", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);

        let saver = InMemorySaver::new();
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-loop"),
        )
        .with_recursion_limit(4);

        let result = engine
            .run(
                &EchoRunner,
                Some(&saver),
                config,
                vec![ChannelWrite::new("input", json!("hello"))],
            )
            .unwrap();

        assert_eq!(result.status, LoopStatus::Done);
        assert_eq!(result.steps_executed, 1);
        assert_eq!(result.tasks_executed, 1);
        assert_eq!(
            result.checkpoint.channel_values.get("output"),
            Some(&json!("hello"))
        );

        let saved = saver.get_tuple(&result.checkpoint_config).unwrap().unwrap();
        assert_eq!(
            saved.checkpoint.channel_values.get("output"),
            Some(&json!("hello"))
        );
    }

    #[test]
    fn stops_when_recursion_limit_is_reached() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("tick".to_owned(), Box::new(LastValue::new("tick")));

        let node_specs = vec![NodeScheduleSpec::new("ticker", vec!["tick".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-limit"),
        )
        .with_recursion_limit(1);

        let result = engine
            .run(
                &TickRunner,
                None,
                config,
                vec![ChannelWrite::new("tick", json!("start"))],
            )
            .unwrap();

        assert_eq!(result.status, LoopStatus::OutOfSteps);
        assert_eq!(result.steps_executed, 1);
        assert_eq!(result.tasks_executed, 1);
    }

    #[test]
    fn surfaces_task_failures() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));

        let node_specs = vec![NodeScheduleSpec::new("bad", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-fail"),
        );

        let error = engine
            .run(
                &FailingRunner,
                None,
                config,
                vec![ChannelWrite::new("input", json!("x"))],
            )
            .unwrap_err();

        assert!(format!("{error}").contains("task execution failed"));
    }

    #[test]
    fn delegates_retries_to_runtime_runner_policy() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));
        channels.insert("output".to_owned(), Box::new(LastValue::new("output")));

        let node_specs = vec![NodeScheduleSpec::new("echo", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-retry"),
        )
        .with_retry_limit(1)
        .with_recursion_limit(3);
        let runner = FlakyRunner::new();

        let result = engine
            .run(
                &runner,
                None,
                config,
                vec![ChannelWrite::new("input", json!("hello"))],
            )
            .unwrap();

        assert_eq!(result.tasks_executed, 1);
        assert_eq!(result.task_reports.len(), 1);
        assert_eq!(result.task_reports[0].attempts, 2);
    }

    #[test]
    fn emits_structured_stream_events_per_task_and_superstep() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));
        channels.insert("output".to_owned(), Box::new(LastValue::new("output")));

        let node_specs = vec![NodeScheduleSpec::new("echo", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let saver = InMemorySaver::new();
        let collector = StreamCollector::new();
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-stream"),
        )
        .with_retry_limit(1)
        .with_recursion_limit(3);

        let _result = engine
            .run_with_stream(
                &EchoRunner,
                Some(&saver),
                config,
                vec![ChannelWrite::new("input", json!("hello"))],
                Some(&collector),
            )
            .unwrap();

        let events = collector.events();
        let has = |name: &str| {
            events.iter().any(|event| {
                event.payload.get("event").and_then(|value| value.as_str()) == Some(name)
            })
        };

        assert!(has("input_applied"));
        assert!(has("step_started"));
        assert!(has("task_started"));
        assert!(has("task_succeeded"));
        assert!(has("writes_applied"));
        assert!(has("checkpoint_saved"));
        assert!(has("loop_finished"));
    }

    #[test]
    fn interrupts_before_task_execution_and_emits_event() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));
        channels.insert("output".to_owned(), Box::new(LastValue::new("output")));

        let node_specs = vec![NodeScheduleSpec::new("echo", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let collector = StreamCollector::new();
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-interrupt-before"),
        )
        .with_recursion_limit(4)
        .with_interrupt_before(InterruptSelector::nodes(vec!["echo".to_owned()]));

        let result = engine
            .run_with_stream(
                &EchoRunner,
                None,
                config,
                vec![ChannelWrite::new("input", json!("hello"))],
                Some(&collector),
            )
            .unwrap();

        assert_eq!(result.status, LoopStatus::InterruptedBefore);
        assert_eq!(result.steps_executed, 0);
        assert_eq!(result.tasks_executed, 0);
        assert_eq!(result.checkpoint.channel_values.get("output"), None);

        let events = collector.events();
        let has = |name: &str| {
            events.iter().any(|event| {
                event.payload.get("event").and_then(|value| value.as_str()) == Some(name)
            })
        };

        assert!(has("interrupt_before"));
        assert!(!has("task_started"));
        assert!(events.iter().any(|event| {
            event.payload.get("event").and_then(|value| value.as_str()) == Some("loop_finished")
                && event.payload.get("status").and_then(|value| value.as_str())
                    == Some("interrupted_before")
        }));
    }

    #[test]
    fn interrupts_after_step_and_emits_event() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));
        channels.insert("output".to_owned(), Box::new(LastValue::new("output")));

        let node_specs = vec![NodeScheduleSpec::new("echo", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let collector = StreamCollector::new();
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-interrupt-after"),
        )
        .with_recursion_limit(4)
        .with_interrupt_after(InterruptSelector::nodes(vec!["echo".to_owned()]));

        let result = engine
            .run_with_stream(
                &EchoRunner,
                None,
                config,
                vec![ChannelWrite::new("input", json!("hello"))],
                Some(&collector),
            )
            .unwrap();

        assert_eq!(result.status, LoopStatus::InterruptedAfter);
        assert_eq!(result.steps_executed, 1);
        assert_eq!(result.tasks_executed, 1);
        assert_eq!(
            result.checkpoint.channel_values.get("output"),
            Some(&json!("hello"))
        );

        let events = collector.events();
        let has = |name: &str| {
            events.iter().any(|event| {
                event.payload.get("event").and_then(|value| value.as_str()) == Some(name)
            })
        };

        assert!(has("task_started"));
        assert!(has("task_succeeded"));
        assert!(has("interrupt_after"));
        assert!(events.iter().any(|event| {
            event.payload.get("event").and_then(|value| value.as_str()) == Some("loop_finished")
                && event.payload.get("status").and_then(|value| value.as_str())
                    == Some("interrupted_after")
        }));
    }

    #[test]
    fn emits_resume_applied_event_for_resume_input_writes() {
        let mut channels: BTreeMap<String, Box<dyn Channel>> = BTreeMap::new();
        channels.insert("input".to_owned(), Box::new(LastValue::new("input")));
        channels.insert("output".to_owned(), Box::new(LastValue::new("output")));

        let node_specs = vec![NodeScheduleSpec::new("echo", vec!["input".to_owned()])];
        let engine = LoopEngine::new(channels, node_specs);
        let collector = StreamCollector::new();
        let config = LoopConfig::new(
            crate::langgraph_rs::checkpoint::base::CheckpointConfig::new("thread-resume"),
        )
        .with_recursion_limit(3);

        let _result = engine
            .run_with_stream(
                &EchoRunner,
                None,
                config,
                vec![
                    ChannelWrite::new(
                        crate::langgraph_rs::checkpoint::base::RESUME_WRITE_CHANNEL,
                        json!({"id": "i1", "value": "continue"}),
                    ),
                    ChannelWrite::new("input", json!("hello")),
                ],
                Some(&collector),
            )
            .unwrap();

        let events = collector.events();
        let resume_event = events
            .iter()
            .find(|event| {
                event.payload.get("event").and_then(|value| value.as_str())
                    == Some("resume_applied")
            })
            .expect("resume_applied event");

        assert_eq!(
            resume_event
                .payload
                .get("resumes")
                .and_then(|value| value.as_u64()),
            Some(1)
        );
    }
}
