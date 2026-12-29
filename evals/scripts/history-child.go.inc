    if req, ok := args.(*RespondWorkflowTaskCompletedRequest); ok && row["scenario"] == "child_workflow" {
        var task tokenpb.Task
        if e := task.Unmarshal(req.GetCompleteRequest().GetTaskToken()); e != nil { panic(e) }
        code := "OK"
        if err != nil { code = serviceerror.ToStatus(err).Code().String() }
        writePeerSidecar(c.dir, "child-tasks.jsonl", map[string]any{
            "call": row, "service_code": code, "workflow": task.WorkflowId, "run": task.RunId,
            "scheduled": task.ScheduledEventId, "started": task.StartedEventId, "attempt": task.Attempt,
        })
    }
