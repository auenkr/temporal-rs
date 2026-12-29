    if observe {
        switch req := args.(type) {
        case *DeleteWorkflowExecutionRequest:
            x := req.GetWorkflowExecution()
            writePeerSidecar(c.dir, "describe-calls.jsonl", map[string]any{
                "call": row, "ns": req.GetNamespaceId(), "workflow": x.GetWorkflowId(), "run": x.GetRunId(),
            })
        case *DescribeWorkflowExecutionRequest:
            if err != nil {
                x := req.GetRequest().GetExecution()
                var wire *status.Status
                select { case result := <-finished: wire = status.Convert(result); default: panic("missing Describe gRPC finish") }
                writePeerSidecar(c.dir, "describe-calls.jsonl", map[string]any{
                    "call": row, "ns": req.GetNamespaceId(), "namespace": req.GetRequest().GetNamespace(),
                    "workflow": x.GetWorkflowId(), "run": x.GetRunId(), "type": fmt.Sprintf("%T", err),
                    "wire": wire.Proto(), "semantic": serviceerror.ToStatus(err).Proto(),
                })
            }
        }
    }
