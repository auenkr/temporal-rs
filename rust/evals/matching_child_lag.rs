// Included only by the isolated Actions build, immediately before a child installs fetched data.
{
    if is_type(&self.parts.partition, TaskQueueType::Workflow)
        && self.parts.partition.partition_id() == 2
        && let Some(gate) = std::env::var_os("MATCHING_CHILD_GATE")
    {
        let name = self.parts.partition.rpc_name();
        while std::fs::read_to_string(&gate).as_deref().ok() == Some(name.as_str()) {
            sleep(std::time::Duration::from_millis(25)).await;
        }
    }
}
