    // Preserve the raw task identity without retaining tokens or payloads.
    decodeTask := func(data []byte) *tokenpb.Task {
        var task tokenpb.Task
        if err := task.Unmarshal(data); err != nil { panic(err) }
        return &task
    }
    switch req := args.(type) {
    case *RespondWorkflowTaskCompletedRequest:
        if err != nil && (string(window) == "eager-cross-legacy" || string(window) == "eager-cross-different-legacy") {
            row["code"], row["message"] = serviceerror.ToStatus(err).Code().String(), serviceerror.ToStatus(err).Message()
        }
        row["behavior"] = req.GetCompleteRequest().GetVersioningBehavior().String()
        row["deployment"], row["version"] = req.GetCompleteRequest().GetDeploymentOptions().GetDeploymentName(), req.GetCompleteRequest().GetDeploymentOptions().GetBuildId()
        stamp := req.GetCompleteRequest().GetWorkerVersionStamp()
        row["versioned"], row["build"] = stamp.GetUseVersioning(), stamp.GetBuildId()
        task := decodeTask(req.GetCompleteRequest().GetTaskToken())
        row["run"] = task.GetRunId()
        var requests, grants []map[string]any
        for _, command := range req.GetCompleteRequest().GetCommands() {
            if a := command.GetScheduleActivityTaskCommandAttributes(); a != nil {
                item := map[string]any{"id": a.GetActivityId(), "eager": a.GetRequestEagerExecution()}
                if string(window) != "mixed-deliver" && string(window) != "mixed-complete" {
                    item["compatible"], item["queue"] = a.GetUseWorkflowBuildId(), a.GetTaskQueue().GetName()
                }
                requests = append(requests, item)
            }
        }
        for _, a := range reply.(*RespondWorkflowTaskCompletedResponse).GetActivityTasks() {
            grant := decodeTask(a.GetTaskToken())
            grants = append(grants, map[string]any{"id": a.GetActivityId(), "run": grant.GetRunId(), "event": grant.GetScheduledEventId(), "attempt": grant.GetAttempt()})
        }
        row["requests"], row["grants"] = requests, grants
    case *RecordActivityTaskStartedRequest:
        row["queue"] = req.GetPollRequest().GetTaskQueue().GetName()
        row["worker"] = req.GetPollRequest().GetIdentity()
        row["deployment"], row["version"] = req.GetPollRequest().GetDeploymentOptions().GetDeploymentName(), req.GetPollRequest().GetDeploymentOptions().GetBuildId()
        row["pollBuild"] = req.GetPollRequest().GetWorkerVersionCapabilities().GetBuildId()
        row["redirectFrom"] = req.GetBuildIdRedirectInfo().GetAssignedBuildId()
        start := reply.(*RecordActivityTaskStartedResponse)
        row["run"], row["event"] = req.GetWorkflowExecution().GetRunId(), req.GetScheduledEventId()
        row["id"] = start.GetScheduledEvent().GetActivityTaskScheduledEventAttributes().GetActivityId()
        row["attempt"] = start.GetAttempt()
    case *RespondActivityTaskCompletedRequest:
        row["deployment"], row["version"] = req.GetCompleteRequest().GetDeploymentOptions().GetDeploymentName(), req.GetCompleteRequest().GetDeploymentOptions().GetBuildId()
        row["worker"] = req.GetCompleteRequest().GetIdentity()
        row["build"] = req.GetCompleteRequest().GetWorkerVersion().GetBuildId()
        task := decodeTask(req.GetCompleteRequest().GetTaskToken())
        row["run"], row["event"] = task.GetRunId(), task.GetScheduledEventId()
        row["id"], row["attempt"] = task.GetActivityId(), task.GetAttempt()
    }
