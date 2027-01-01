// Injected only into the Actions checkout. Keep target admission and the
// standard Frontend path unmodified. This fixture changes the sender address.
if request.request_id.starts_with("sched-auto-") && !request.completion_callbacks.is_empty() {
    let channel=tonic::transport::Endpoint::from_static("http://127.0.0.1:17239").connect().await
        .map_err(|e|ServiceError::unavailable(e.to_string()))?;
    let mut client=public::workflow_service_client::WorkflowServiceClient::new(channel);
    let response=client.start_workflow_execution(tonic::Request::new(request.clone())).await.map_err(ServiceError::from)?;
    return Ok(BufferedStart{
        request_id:request.request_id.clone(),workflow_id:request.workflow_id.clone(),run_id:response.into_inner().run_id,
        start_time:Some(temporal_common::timestamp::to_proto_timestamp(shard.now())),..Default::default()
    });
}
