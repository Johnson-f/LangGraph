use serde_json::Value;

use crate::langgraph_rs::{
    cache::base::CacheNamespace,
    core::types::{NodeExecutionResult, TaskDescriptor},
};

#[derive(Debug, Clone)]
pub struct RunnerConfig {
    pub max_attempts: u32,
    pub cache_namespace: CacheNamespace,
    pub cache_ttl_millis: Option<u64>,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            cache_namespace: vec!["runtime".to_owned(), "runner".to_owned(), "task".to_owned()],
            cache_ttl_millis: None,
        }
    }
}

impl RunnerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    pub fn with_retry_limit(self, retry_limit: u32) -> Self {
        self.with_max_attempts(retry_limit.saturating_add(1))
    }

    pub fn with_cache_namespace(mut self, cache_namespace: CacheNamespace) -> Self {
        self.cache_namespace = cache_namespace;
        self
    }

    pub fn with_cache_ttl_millis(mut self, cache_ttl_millis: u64) -> Self {
        self.cache_ttl_millis = Some(cache_ttl_millis);
        self
    }
}

#[derive(Debug, Clone)]
pub struct TaskExecutionRequest {
    pub task: TaskDescriptor,
    pub input: Value,
    pub step: u64,
    pub recursion_limit: u64,
}

#[derive(Debug, Clone)]
pub struct TaskExecutionResult {
    pub task: TaskDescriptor,
    pub output: NodeExecutionResult,
    pub attempts: u32,
}
