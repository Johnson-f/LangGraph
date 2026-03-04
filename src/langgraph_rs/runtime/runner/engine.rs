use std::collections::BTreeMap;

use crate::langgraph_rs::{
    cache::base::{
        Cache, CacheKey, CacheSetOptions, cache_value_to_node_result, node_result_to_cache_value,
    },
    core::types::{ExecutionContext, NodeExecutionErrorKind},
    runtime::{
        r#loop::LoopNodeRunner,
        streaming::{RuntimeEvent, RuntimeStream},
    },
};

use super::{RunnerConfig, RunnerError, TaskExecutionRequest, TaskExecutionResult};

#[derive(Clone)]
pub struct TaskRunner<'a> {
    node_runner: &'a dyn LoopNodeRunner,
    config: RunnerConfig,
    stream: Option<&'a dyn RuntimeStream>,
    cache: Option<&'a dyn Cache>,
}

impl<'a> TaskRunner<'a> {
    pub fn new(node_runner: &'a dyn LoopNodeRunner, config: RunnerConfig) -> Self {
        Self {
            node_runner,
            config,
            stream: None,
            cache: None,
        }
    }

    pub fn with_stream(mut self, stream: Option<&'a dyn RuntimeStream>) -> Self {
        self.stream = stream;
        self
    }

    pub fn with_cache(mut self, cache: Option<&'a dyn Cache>) -> Self {
        self.cache = cache;
        self
    }

    pub fn execute(
        &self,
        request: TaskExecutionRequest,
    ) -> Result<TaskExecutionResult, RunnerError> {
        let cache_key = self
            .cache
            .map(|_| cache_key_for_request(&self.config, &request));
        if let (Some(cache), Some(cache_key)) = (self.cache, cache_key.as_ref()) {
            match cache.get(cache_key) {
                Ok(Some(item)) => {
                    if let Ok(output) = cache_value_to_node_result(&item.value) {
                        emit(
                            self.stream,
                            RuntimeEvent::TaskCacheHit {
                                step: request.step,
                                task_id: request.task.id.clone(),
                                node: request.task.name.clone(),
                            },
                        );
                        emit(
                            self.stream,
                            RuntimeEvent::TaskSucceeded {
                                step: request.step,
                                task_id: request.task.id.clone(),
                                node: request.task.name.clone(),
                                attempts: 0,
                                writes: output.writes.len(),
                                sends: output.sends.len(),
                                has_return_value: output.return_value.is_some(),
                            },
                        );
                        return Ok(TaskExecutionResult {
                            task: request.task,
                            output,
                            attempts: 0,
                        });
                    }
                    emit(
                        self.stream,
                        RuntimeEvent::TaskCacheMiss {
                            step: request.step,
                            task_id: request.task.id.clone(),
                            node: request.task.name.clone(),
                        },
                    );
                }
                Ok(None) | Err(_) => {
                    emit(
                        self.stream,
                        RuntimeEvent::TaskCacheMiss {
                            step: request.step,
                            task_id: request.task.id.clone(),
                            node: request.task.name.clone(),
                        },
                    );
                }
            }
        }

        let max_attempts = self.config.max_attempts.max(1);
        let mut attempts: u32 = 0;

        loop {
            attempts = attempts.saturating_add(1);
            let ctx = ExecutionContext {
                task: &request.task,
                step: request.step,
                recursion_limit: request.recursion_limit,
            };
            emit(
                self.stream,
                RuntimeEvent::TaskStarted {
                    step: request.step,
                    task_id: request.task.id.clone(),
                    node: request.task.name.clone(),
                    attempt: attempts,
                },
            );

            match self
                .node_runner
                .execute(&request.task.name, request.input.clone(), ctx)
            {
                Ok(output) => {
                    if let (Some(cache), Some(cache_key)) = (self.cache, cache_key.as_ref()) {
                        let mut metadata = BTreeMap::new();
                        metadata.insert(
                            "task_id".to_owned(),
                            serde_json::json!(request.task.id.clone()),
                        );
                        metadata.insert(
                            "node".to_owned(),
                            serde_json::json!(request.task.name.clone()),
                        );
                        metadata.insert("step".to_owned(), serde_json::json!(request.step));
                        let mut options = CacheSetOptions::new().with_metadata(metadata);
                        if let Some(ttl_millis) = self.config.cache_ttl_millis {
                            options = options.with_ttl_millis(ttl_millis);
                        }

                        let cached_value = node_result_to_cache_value(&output);
                        if cache.set(cache_key, cached_value, options).is_ok() {
                            emit(
                                self.stream,
                                RuntimeEvent::TaskCacheStored {
                                    step: request.step,
                                    task_id: request.task.id.clone(),
                                    node: request.task.name.clone(),
                                    ttl_millis: self.config.cache_ttl_millis,
                                },
                            );
                        }
                    }
                    emit(
                        self.stream,
                        RuntimeEvent::TaskSucceeded {
                            step: request.step,
                            task_id: request.task.id.clone(),
                            node: request.task.name.clone(),
                            attempts,
                            writes: output.writes.len(),
                            sends: output.sends.len(),
                            has_return_value: output.return_value.is_some(),
                        },
                    );
                    return Ok(TaskExecutionResult {
                        task: request.task,
                        output,
                        attempts,
                    });
                }
                Err(err) => {
                    let can_retry =
                        err.kind == NodeExecutionErrorKind::Retryable && attempts < max_attempts;
                    if can_retry {
                        emit(
                            self.stream,
                            RuntimeEvent::TaskRetrying {
                                step: request.step,
                                task_id: request.task.id.clone(),
                                node: request.task.name.clone(),
                                attempt: attempts,
                                message: err.message.clone(),
                            },
                        );
                        continue;
                    }
                    emit(
                        self.stream,
                        RuntimeEvent::TaskFailed {
                            step: request.step,
                            task_id: request.task.id.clone(),
                            node: request.task.name.clone(),
                            attempts,
                            kind: error_kind(err.kind).to_owned(),
                            message: err.message.clone(),
                        },
                    );
                    return Err(RunnerError::Execution {
                        task_id: request.task.id,
                        node: request.task.name,
                        attempts,
                        kind: err.kind,
                        message: err.message,
                    });
                }
            }
        }
    }
}

fn emit(stream: Option<&dyn RuntimeStream>, event: RuntimeEvent) {
    if let Some(stream) = stream {
        stream.emit(event.into_stream_event());
    }
}

fn cache_key_for_request(config: &RunnerConfig, request: &TaskExecutionRequest) -> CacheKey {
    let canonical_input = canonical_json_string(&request.input);
    let cache_key = format!(
        "node={};task={};step={};recursion_limit={};input={}",
        request.task.name, request.task.id, request.step, request.recursion_limit, canonical_input
    );
    CacheKey::new(config.cache_namespace.clone(), cache_key)
}

fn canonical_json_string(value: &serde_json::Value) -> String {
    let canonical = canonicalize_json(value);
    serde_json::to_string(&canonical).unwrap_or_else(|_| "null".to_owned())
}

fn canonicalize_json(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sorted = std::collections::BTreeMap::<String, serde_json::Value>::new();
            for (key, val) in map {
                sorted.insert(key.clone(), canonicalize_json(val));
            }
            let mut ordered = serde_json::Map::new();
            for (key, val) in sorted {
                ordered.insert(key, val);
            }
            serde_json::Value::Object(ordered)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonicalize_json).collect())
        }
        _ => value.clone(),
    }
}

fn error_kind(kind: NodeExecutionErrorKind) -> &'static str {
    match kind {
        NodeExecutionErrorKind::Retryable => "retryable",
        NodeExecutionErrorKind::Fatal => "fatal",
        NodeExecutionErrorKind::Interrupted => "interrupted",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };

    use serde_json::json;

    use crate::langgraph_rs::{
        cache::memory::InMemoryCache,
        core::types::{
            ExecutionContext, NodeExecutionError, NodeExecutionErrorKind, NodeExecutionResult,
            TaskDescriptor, TaskPathPart,
        },
        runtime::{
            r#loop::LoopNodeRunner,
            runner::{RunnerConfig, RunnerError, TaskExecutionRequest, TaskRunner},
            streaming::StreamCollector,
        },
    };

    struct FlakyRunner {
        attempts: Arc<AtomicU32>,
    }

    impl LoopNodeRunner for FlakyRunner {
        fn execute(
            &self,
            _node_name: &str,
            _input: serde_json::Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            let current = self.attempts.fetch_add(1, Ordering::SeqCst);
            if current == 0 {
                Err(NodeExecutionError {
                    kind: NodeExecutionErrorKind::Retryable,
                    message: "try again".to_owned(),
                })
            } else {
                Ok(NodeExecutionResult::default().with_return_value(json!("ok")))
            }
        }
    }

    struct AlwaysRetryableRunner;

    impl LoopNodeRunner for AlwaysRetryableRunner {
        fn execute(
            &self,
            _node_name: &str,
            _input: serde_json::Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            Err(NodeExecutionError {
                kind: NodeExecutionErrorKind::Retryable,
                message: "still failing".to_owned(),
            })
        }
    }

    struct CountingSuccessRunner {
        calls: Arc<AtomicU32>,
    }

    impl LoopNodeRunner for CountingSuccessRunner {
        fn execute(
            &self,
            _node_name: &str,
            _input: serde_json::Value,
            _ctx: ExecutionContext<'_>,
        ) -> Result<NodeExecutionResult, NodeExecutionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(NodeExecutionResult::default().with_return_value(json!("ok")))
        }
    }

    #[test]
    fn retries_retryable_errors_until_success() {
        let attempts = Arc::new(AtomicU32::new(0));
        let runner = FlakyRunner {
            attempts: attempts.clone(),
        };
        let task_runner = TaskRunner::new(&runner, RunnerConfig::new().with_retry_limit(2));

        let result = task_runner
            .execute(TaskExecutionRequest {
                task: TaskDescriptor::new(
                    "t1",
                    "node",
                    vec![TaskPathPart::Name("pull".to_owned())],
                ),
                input: json!({"x": 1}),
                step: 0,
                recursion_limit: 10,
            })
            .unwrap();

        assert_eq!(result.attempts, 2);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn returns_error_after_retry_budget_is_exhausted() {
        let runner = AlwaysRetryableRunner;
        let task_runner = TaskRunner::new(&runner, RunnerConfig::new().with_retry_limit(1));

        let error = task_runner
            .execute(TaskExecutionRequest {
                task: TaskDescriptor::new(
                    "t2",
                    "node",
                    vec![TaskPathPart::Name("pull".to_owned())],
                ),
                input: json!({}),
                step: 0,
                recursion_limit: 10,
            })
            .unwrap_err();

        match error {
            RunnerError::Execution { attempts, kind, .. } => {
                assert_eq!(attempts, 2);
                assert_eq!(kind, NodeExecutionErrorKind::Retryable);
            }
        }
    }

    #[test]
    fn emits_structured_task_lifecycle_events() {
        let attempts = Arc::new(AtomicU32::new(0));
        let runner = FlakyRunner {
            attempts: attempts.clone(),
        };
        let collector = StreamCollector::new();
        let task_runner = TaskRunner::new(&runner, RunnerConfig::new().with_retry_limit(2))
            .with_stream(Some(&collector));

        let _result = task_runner
            .execute(TaskExecutionRequest {
                task: TaskDescriptor::new(
                    "t3",
                    "node",
                    vec![TaskPathPart::Name("pull".to_owned())],
                ),
                input: json!({}),
                step: 2,
                recursion_limit: 10,
            })
            .unwrap();

        let events = collector.events();
        assert!(events.iter().any(
            |event| event.payload.get("event").and_then(|v| v.as_str()) == Some("task_started")
        ));
        assert!(
            events
                .iter()
                .any(|event| event.payload.get("event").and_then(|v| v.as_str())
                    == Some("task_retrying"))
        );
        assert!(
            events
                .iter()
                .any(|event| event.payload.get("event").and_then(|v| v.as_str())
                    == Some("task_succeeded"))
        );
    }

    #[test]
    fn uses_cache_for_task_level_memoization() {
        let calls = Arc::new(AtomicU32::new(0));
        let runner = CountingSuccessRunner {
            calls: calls.clone(),
        };
        let cache = InMemoryCache::new();
        let collector = StreamCollector::new();
        let config = RunnerConfig::new()
            .with_retry_limit(0)
            .with_cache_ttl_millis(60_000);
        let task_runner = TaskRunner::new(&runner, config)
            .with_cache(Some(&cache))
            .with_stream(Some(&collector));
        let request = TaskExecutionRequest {
            task: TaskDescriptor::new(
                "t-cache",
                "node",
                vec![TaskPathPart::Name("pull".to_owned())],
            ),
            input: json!({"x": 1}),
            step: 7,
            recursion_limit: 10,
        };

        let first = task_runner.execute(request.clone()).unwrap();
        let second = task_runner.execute(request).unwrap();

        assert_eq!(first.attempts, 1);
        assert_eq!(second.attempts, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let events = collector.events();
        let has = |name: &str| {
            events.iter().any(|event| {
                event.payload.get("event").and_then(|value| value.as_str()) == Some(name)
            })
        };

        assert!(has("task_cache_miss"));
        assert!(has("task_cache_stored"));
        assert!(has("task_cache_hit"));
    }
}
