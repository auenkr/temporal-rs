use serde::{Deserialize, Serialize};

pub const RECLAIM_WORKFLOW: &str = "temporal-sys-reclaim-namespace-resources-workflow";

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct DeleteExecutionsConfig {
    #[serde(rename = "DeleteActivityRPS")]
    pub delete_activity_rps: i64,
    pub page_size: i64,
    pub pages_per_execution: i64,
    pub concurrent_delete_executions_activities: i64,
}

impl DeleteExecutionsConfig {
    pub fn apply_defaults(&mut self) {
        if self.delete_activity_rps <= 0 {
            self.delete_activity_rps = 100;
        }
        if self.page_size <= 0 {
            self.page_size = 1000;
        }
        if self.pages_per_execution <= 0 {
            self.pages_per_execution = 256;
        }
        let concurrent = &mut self.concurrent_delete_executions_activities;
        if *concurrent <= 0 {
            *concurrent = 4;
        }
        *concurrent = (*concurrent).min(256).min(self.pages_per_execution);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ReclaimResourcesParams {
    pub namespace: String,
    #[serde(rename = "NamespaceID")]
    pub namespace_id: String,
    pub config: DeleteExecutionsConfig,
    pub total_executions_count: i64,
    pub previous_success_count: i64,
    pub previous_error_count: i64,
    pub continue_as_new_count: i64,
    pub next_page_token: Option<String>,
    pub first_run_start_time: String,
    pub namespace_delete_delay: i64,
}

impl Default for ReclaimResourcesParams {
    fn default() -> Self {
        Self {
            namespace: String::new(),
            namespace_id: String::new(),
            config: DeleteExecutionsConfig::default(),
            total_executions_count: 0,
            previous_success_count: 0,
            previous_error_count: 0,
            continue_as_new_count: 0,
            next_page_token: None,
            first_run_start_time: "0001-01-01T00:00:00Z".into(),
            namespace_delete_delay: 0,
        }
    }
}
