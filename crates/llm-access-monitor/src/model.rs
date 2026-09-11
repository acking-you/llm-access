//! Versioned monitoring data; unavailable counters remain null, never zero.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub(crate) type Metrics = BTreeMap<String, Option<f64>>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Entity {
    pub id: String,
    pub label: String,
    pub metrics: Metrics,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Process {
    pub id: String,
    pub pid: u32,
    pub ppid: u32,
    pub name: String,
    pub service: String,
    pub state: String,
    pub started_at_ms: i64,
    pub cgroup: Option<String>,
    pub metrics: Metrics,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Event {
    pub sampled_at_ms: i64,
    pub kind: String,
    pub process_id: String,
    pub pid: u32,
    pub name: String,
    pub service: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub schema_version: u32,
    pub host: String,
    pub boot_id: String,
    pub kernel: String,
    pub sampled_at_ms: i64,
    pub sample_duration_ms: u64,
    pub cpu_count: usize,
    pub metrics: Metrics,
    pub cpus: Vec<Entity>,
    pub processes: Vec<Process>,
    pub cgroups: Vec<Entity>,
    pub disks: Vec<Entity>,
    pub networks: Vec<Entity>,
    pub filesystems: Vec<Entity>,
    pub events: Vec<Event>,
    pub warnings: Vec<String>,
}

pub(crate) fn metric(metrics: &mut Metrics, name: &str, value: impl Into<Option<f64>>) {
    metrics.insert(name.to_owned(), value.into().filter(|value| value.is_finite()));
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
