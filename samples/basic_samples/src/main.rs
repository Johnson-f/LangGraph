use std::error::Error;
use std::sync::Arc;

use LangGraph::prelude::*;

type AppResult<T> = Result<T, Box<dyn Error>>;

fn main() -> AppResult<()> {
    println!("LangGraph Rust basic sample");

    let graph = build_graph()?;
    let runner = build_runner()?;

    run_compiled_graph_with_checkpoint(&graph, &runner)?;
    run_loop_engine_with_cache_and_stream(&graph, &runner)?;
    run_in_memory_store_sample()?;

    Ok(())
}

fn build_graph() -> Result<CompiledGraph, GraphError> {
    let mut builder = GraphBuilder::new();
    builder
        .add_channel("input", Box::new(LastValue::new("input")))?
        .add_channel("normalized", Box::new(LastValue::new("normalized")))?
        .add_channel("answer", Box::new(LastValue::new("answer")))?
        .add_channel("chat_messages", Box::new(LastValue::new("chat_messages")))?
        .add_node_with_triggers("normalize", vec!["input".to_owned()])?
        .add_node("answer")?
        .add_node("emit_messages")?
        .set_node_input_channels("normalize", vec!["input".to_owned()])?
        .set_node_input_channels("answer", vec!["normalized".to_owned()])?
        .set_node_input_channels("emit_messages", vec!["answer".to_owned()])?
        .add_edge("normalize", "answer", "normalized")?
        .add_edge("answer", "emit_messages", "answer")?;
    builder.compile()
}

fn build_runner() -> AppResult<AdapterRunner> {
    let llm_runtime = Arc::new(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?,
    );

    AdapterRunner::default()
        .with_node(
            "normalize",
            FnAdapterNode::new(|input, _ctx| {
                let raw = input
                    .get("input")
                    .and_then(|value| value.as_str())
                    .ok_or_else(|| NodeExecutionError::fatal("missing string field 'input'"))?;
                let normalized = raw.trim().to_lowercase();
                Ok(NodeExecutionResult::default()
                    .with_write(ChannelWrite::new("normalized", normalized.into())))
            }),
        )?
        .with_node("answer", {
            let llm_runtime = Arc::clone(&llm_runtime);
            RigNodeAdapter::from_text_handler("answer", move |input, ctx| {
                let normalized = input
                    .get("normalized")
                    .and_then(|value| value.as_str())
                    .ok_or_else(|| {
                        NodeExecutionError::fatal("missing string field 'normalized'")
                    })?;

                // Keep the sample runnable offline by default.
                if std::env::var("USE_REAL_LLM").ok().as_deref() != Some("1") {
                    return Ok(format!(
                        "Step {} answer for '{}'",
                        ctx.step,
                        normalized.replace('\n', " ")
                    ));
                }

                let prompt =
                    format!("You are a concise assistant. Reply in one sentence to: {normalized}");

                let llm_text = llm_runtime.block_on(async {
                    use rig::{
                        client::{CompletionClient, ProviderClient},
                        completion::Prompt,
                        providers::openrouter,
                    };

                    let api_key = std::env::var("OPENROUTER_API_KEY").map_err(|_| {
                        NodeExecutionError::fatal(
                            "USE_REAL_LLM=1 requires OPENROUTER_API_KEY to be set",
                        )
                    })?;
                    let model_id = std::env::var("OPENROUTER_MODEL")
                        .unwrap_or_else(|_| "sourceful/riverflow-v2-pro".to_owned());
                    let client = openrouter::Client::from_val(api_key.into());
                    let agent = client.agent(model_id).build();

                    agent
                        .prompt(prompt)
                        .await
                        .map_err(|err| RigNodeAdapter::map_provider_error(err.to_string()))
                })?;

                Ok(llm_text)
            })
        })?
        .with_node(
            "emit_messages",
            LangChainNodeAdapter::from_message_handler("chat_messages", |input, _ctx| {
                let answer = input
                    .get("answer")
                    .and_then(|value| value.as_str())
                    .ok_or_else(|| NodeExecutionError::fatal("missing string field 'answer'"))?;
                Ok(vec![
                    format!("assistant: {answer}"),
                    "system: basic sample complete".to_owned(),
                ])
            }),
        )
        .map_err(|err| err.into())
}

fn run_compiled_graph_with_checkpoint(
    graph: &CompiledGraph,
    runner: &AdapterRunner,
) -> AppResult<()> {
    println!("\n--- 1) CompiledGraph + AdapterRunner + InMemorySaver ---");

    let saver = InMemorySaver::new();
    let checkpoint_config = CheckpointConfig::new("basic-sample-thread");
    let config = LoopConfig::new(checkpoint_config.clone()).with_recursion_limit(12);

    let result = graph.run(
        runner,
        Some(&saver),
        config,
        vec![ChannelWrite::new(
            "input",
            "   Hello from LangGraph Rust sample   ".into(),
        )],
    )?;

    println!("status: {:?}", result.status);
    println!(
        "normalized: {:?}",
        result.checkpoint.channel_values.get("normalized")
    );
    println!(
        "answer: {:?}",
        result.checkpoint.channel_values.get("answer")
    );
    println!(
        "chat_messages: {:?}",
        result.checkpoint.channel_values.get("chat_messages")
    );

    let saved_checkpoint = saver
        .get(&checkpoint_config)?
        .ok_or("expected checkpoint to exist")?;
    println!("saved checkpoint id: {}", saved_checkpoint.id);

    Ok(())
}

fn run_loop_engine_with_cache_and_stream(
    graph: &CompiledGraph,
    runner: &AdapterRunner,
) -> AppResult<()> {
    println!("\n--- 2) LoopEngine + InMemoryCache + StreamCollector ---");

    let definition = graph.definition().clone();
    let node_specs = definition.to_scheduler_specs();
    let loop_engine = LoopEngine::new(definition.channels, node_specs);

    let saver = InMemorySaver::new();
    let cache = InMemoryCache::new();
    let stream = StreamCollector::new();

    let run_once = |stream: &StreamCollector| -> Result<(), LoopError> {
        loop_engine.run_with_stream_and_cache(
            runner,
            Some(&saver),
            LoopConfig::new(CheckpointConfig::new("basic-sample-cache-thread")),
            vec![ChannelWrite::new("input", "cache this input".into())],
            Some(stream),
            Some(&cache),
        )?;
        Ok(())
    };

    run_once(&stream)?;
    let first_events = stream.events();
    let first_hits = count_runtime_events(&first_events, "task_cache_hit");
    let first_misses = count_runtime_events(&first_events, "task_cache_miss");
    println!("first run -> cache hits: {first_hits}, cache misses: {first_misses}");

    stream.clear();
    run_once(&stream)?;
    let second_events = stream.events();
    let second_hits = count_runtime_events(&second_events, "task_cache_hit");
    let second_misses = count_runtime_events(&second_events, "task_cache_miss");
    println!("second run -> cache hits: {second_hits}, cache misses: {second_misses}");

    Ok(())
}

fn run_in_memory_store_sample() -> AppResult<()> {
    println!("\n--- 3) InMemoryStore ---");

    let store = InMemoryStore::new();
    let ns = vec!["samples".to_owned(), "basic".to_owned()];

    store.put(&ns, "note-1", "langgraph sample".into())?;
    store.put_with_embedding(&ns, "note-2", "cache example".into(), vec![1.0, 0.0, 0.0])?;
    store.put_with_embedding(&ns, "note-3", "other memory".into(), vec![0.2, 0.9, 0.0])?;

    let text_hits = store.search(
        &StoreSearchQuery::new("cache").with_namespace_prefix(vec!["samples".to_owned()]),
    )?;
    let vector_hits = store.vector_search(
        &StoreVectorQuery::new(vec![1.0, 0.0, 0.0])
            .with_namespace_prefix(vec!["samples".to_owned()])
            .with_limit(2),
    )?;

    println!("text search hits: {}", text_hits.len());
    println!("vector search hits: {}", vector_hits.len());
    if let Some(top) = vector_hits.first() {
        println!(
            "top vector match: {} (score: {:.4})",
            top.item.key, top.score
        );
    }

    Ok(())
}

fn count_runtime_events(events: &[StreamEvent], event_name: &str) -> usize {
    events
        .iter()
        .filter(|event| {
            event.payload.get("event").and_then(|value| value.as_str()) == Some(event_name)
        })
        .count()
}
