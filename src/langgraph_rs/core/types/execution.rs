use async_trait::async_trait;
use serde_json::Value;
use thiserror::Error;

use super::{ChannelWrite, SendPacket, TaskDescriptor};

#[derive(Debug, Clone, Default)]
pub struct NodeExecutionResult {
    pub writes: Vec<ChannelWrite>,
    pub sends: Vec<SendPacket>,
    pub return_value: Option<Value>,
    pub custom_events: Vec<Value>,
}

impl NodeExecutionResult {
    pub fn with_write(mut self, write: ChannelWrite) -> Self {
        self.writes.push(write);
        self
    }

    pub fn with_send(mut self, send: SendPacket) -> Self {
        self.sends.push(send);
        self
    }

    pub fn with_return_value(mut self, value: Value) -> Self {
        self.return_value = Some(value);
        self
    }

    pub fn with_custom_event(mut self, event: Value) -> Self {
        self.custom_events.push(event);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeExecutionErrorKind {
    Retryable,
    Fatal,
    Interrupted,
}

#[derive(Debug, Clone, Error)]
#[error("{message}")]
pub struct NodeExecutionError {
    pub kind: NodeExecutionErrorKind,
    pub message: String,
}

impl NodeExecutionError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            kind: NodeExecutionErrorKind::Retryable,
            message: message.into(),
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            kind: NodeExecutionErrorKind::Fatal,
            message: message.into(),
        }
    }

    pub fn interrupted(message: impl Into<String>) -> Self {
        Self {
            kind: NodeExecutionErrorKind::Interrupted,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ExecutionContext<'a> {
    pub task: &'a TaskDescriptor,
    pub step: u64,
    pub recursion_limit: u64,
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    async fn execute(
        &self,
        input: Value,
        ctx: ExecutionContext<'_>,
    ) -> Result<NodeExecutionResult, NodeExecutionError>;
}
