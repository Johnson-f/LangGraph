use std::collections::BTreeSet;

use serde_json::Value;

use crate::langgraph_rs::{
    checkpoint::base::{Checkpoint, CheckpointConfig},
    core::types::{
        ChannelName, ChannelWrite, ExecutionContext, NodeExecutionError, NodeExecutionResult,
        TaskDescriptor,
    },
    runtime::interrupts::InterruptSelector,
};

#[derive(Debug, Clone)]
pub struct LoopConfig {
    pub checkpoint_config: CheckpointConfig,
    pub recursion_limit: u64,
    pub retry_limit: u32,
    pub tasks_channel: String,
    pub interrupt_before: InterruptSelector,
    pub interrupt_after: InterruptSelector,
}

impl LoopConfig {
    pub fn new(checkpoint_config: CheckpointConfig) -> Self {
        Self {
            checkpoint_config,
            recursion_limit: 25,
            retry_limit: 0,
            tasks_channel: "__pregel_tasks".to_owned(),
            interrupt_before: InterruptSelector::none(),
            interrupt_after: InterruptSelector::none(),
        }
    }

    pub fn with_recursion_limit(mut self, recursion_limit: u64) -> Self {
        self.recursion_limit = recursion_limit;
        self
    }

    pub fn with_tasks_channel(mut self, tasks_channel: impl Into<String>) -> Self {
        self.tasks_channel = tasks_channel.into();
        self
    }

    pub fn with_retry_limit(mut self, retry_limit: u32) -> Self {
        self.retry_limit = retry_limit;
        self
    }

    pub fn with_interrupt_before(mut self, interrupt_before: InterruptSelector) -> Self {
        self.interrupt_before = interrupt_before;
        self
    }

    pub fn with_interrupt_after(mut self, interrupt_after: InterruptSelector) -> Self {
        self.interrupt_after = interrupt_after;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopStatus {
    Done,
    OutOfSteps,
    InterruptedBefore,
    InterruptedAfter,
}

#[derive(Debug, Clone)]
pub struct LoopTaskReport {
    pub step: u64,
    pub task: TaskDescriptor,
    pub attempts: u32,
    pub writes: Vec<ChannelWrite>,
}

#[derive(Debug, Clone)]
pub struct LoopRunSummary {
    pub status: LoopStatus,
    pub steps_executed: u64,
    pub tasks_executed: usize,
    pub checkpoint: Checkpoint,
    pub checkpoint_config: CheckpointConfig,
    pub updated_channels: BTreeSet<ChannelName>,
    pub task_reports: Vec<LoopTaskReport>,
}

pub trait LoopNodeRunner: Send + Sync {
    fn execute(
        &self,
        node_name: &str,
        input: Value,
        ctx: ExecutionContext<'_>,
    ) -> Result<NodeExecutionResult, NodeExecutionError>;
}
