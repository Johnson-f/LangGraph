use std::collections::BTreeSet;

use crate::langgraph_rs::core::types::TaskDescriptor;

use super::InterruptSelector;

pub fn should_interrupt(tasks: &[TaskDescriptor], selector: &InterruptSelector) -> bool {
    if !selector.is_enabled() {
        return false;
    }
    tasks.iter().any(|task| selector.matches_task(task))
}

pub fn interrupted_nodes(tasks: &[TaskDescriptor], selector: &InterruptSelector) -> Vec<String> {
    if !selector.is_enabled() {
        return Vec::new();
    }

    let mut nodes = BTreeSet::<String>::new();
    for task in tasks {
        if selector.matches_task(task) {
            nodes.insert(task.name.clone());
        }
    }

    nodes.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use crate::langgraph_rs::core::types::{TaskDescriptor, TaskPathPart};

    use super::{interrupted_nodes, should_interrupt};
    use crate::langgraph_rs::runtime::interrupts::InterruptSelector;

    fn task(id: &str, node: &str) -> TaskDescriptor {
        TaskDescriptor::new(id, node, vec![TaskPathPart::Name("pull".to_owned())])
    }

    #[test]
    fn should_interrupt_when_any_task_matches() {
        let tasks = vec![task("t1", "a"), task("t2", "b")];

        assert!(should_interrupt(
            &tasks,
            &InterruptSelector::nodes(vec!["b".to_owned()])
        ));
        assert!(!should_interrupt(
            &tasks,
            &InterruptSelector::nodes(vec!["c".to_owned()])
        ));
    }

    #[test]
    fn returns_sorted_unique_interrupted_nodes() {
        let tasks = vec![task("t1", "z"), task("t2", "a"), task("t3", "z")];
        let nodes = interrupted_nodes(&tasks, &InterruptSelector::all());

        assert_eq!(nodes, vec!["a".to_owned(), "z".to_owned()]);
    }
}
