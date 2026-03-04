use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub type InterruptId = String;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Interrupt {
    pub id: InterruptId,
    pub value: Value,
}

impl Interrupt {
    pub fn new(value: Value) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            value,
        }
    }

    pub fn with_id(id: impl Into<InterruptId>, value: Value) -> Self {
        Self {
            id: id.into(),
            value,
        }
    }
}
