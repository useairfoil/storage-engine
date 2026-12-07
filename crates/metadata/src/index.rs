use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::WalRange;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDelta {
    pub id: Uuid,
    pub range: WalRange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexRebaseDelta {
    pub id: Uuid,
    pub seq: u64,
    pub applied_through: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcceptedIndexDelta {
    Materialize(IndexDelta),
    Rebase(IndexRebaseDelta),
}
