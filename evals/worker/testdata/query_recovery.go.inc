// Compiled only into the disposable Frontend. One job per eval namespace.
var recoveryPages sync.Mutex

func recoveryID(job string, x *commonpb.WorkflowExecution) string {
	return uuid.NewSHA1(uuid.Nil, []byte(job+":cancel:"+x.WorkflowId+":"+x.RunId)).String()
}

// Install a complete immutable record, including its directory entry, before
// exposing a target to either Worker. A conflicting writer fails closed.
func recoverySave(dir, name string, data []byte) error {
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil { return err }
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil { err = f.Sync() }
	closeErr := f.Close()
	if err != nil { return err }
	if closeErr != nil { return closeErr }
	if err = os.Link(f.Name(), dir+"/"+name); err != nil {
		if !os.IsExist(err) { return err }
		prior, readErr := os.ReadFile(dir+"/"+name)
		if readErr != nil || string(prior) != string(data) { return fmt.Errorf("conflicting record %s", name) }
	}
	d, err := os.Open(dir)
	if err != nil { return err }
	defer d.Close()
	return d.Sync()
}

func recoveryPage(dir string, req *workflowservice.ListWorkflowExecutionsRequest, page *workflowservice.ListWorkflowExecutionsResponse) error {
	recoveryPages.Lock()
	defer recoveryPages.Unlock()
	job := req.Namespace+"-cancel-job"
	name := fmt.Sprintf("page-%x", sha256.Sum256([]byte(job+"\x00"+req.Query+"\x00"+string(req.NextPageToken))))
	prior, err := os.ReadFile(dir+"/"+name)
	if err == nil {
		if err := proto.Unmarshal(prior, page); err != nil { return err }
		fmt.Printf("recovery-page %s %x\n", req.Namespace, req.NextPageToken)
	} else if os.IsNotExist(err) {
		data, err := proto.Marshal(page)
		if err != nil { return err }
		if err := recoverySave(dir, name, data); err != nil { return err }
	} else { return err }
	for _, row := range page.Executions {
		x := row.GetExecution()
		if x.GetRunId() == "" || x.GetWorkflowId() == "" { return fmt.Errorf("missing target run") }
		if err := recoverySave(dir, "intent-"+recoveryID(job, x), []byte(job+"\n"+x.WorkflowId+"\n"+x.RunId)); err != nil { return err }
	}
	return nil
}

// Only the persisted first writer can claim an effect. A duplicate success
// response from RequestCancelWorkflowExecution alone is insufficient.
func (wh *WorkflowHandler) recoveryWinner(ctx context.Context, dir, nsID string, req *workflowservice.RequestCancelWorkflowExecutionRequest) (bool, error) {
	x := req.WorkflowExecution
	job := req.Namespace+"-cancel-job"
	id := recoveryID(job, x)
	intent, err := os.ReadFile(dir+"/intent-"+id)
	if err != nil || string(intent) != job+"\n"+x.WorkflowId+"\n"+x.RunId || id != req.RequestId {
		return false, serviceerror.NewFailedPrecondition("unselected operation")
	}
	d, err := wh.historyClient.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: nsID, Execution: x})
	if err != nil { return false, serviceerror.NewUnavailable(err.Error()) }
	ms := d.GetDatabaseMutableState()
	info, state := ms.GetExecutionInfo(), ms.GetExecutionState()
	if info.GetNamespaceId() != nsID || info.GetWorkflowId() != x.WorkflowId || state.GetRunId() != x.RunId {
		return false, serviceerror.NewFailedPrecondition("target mismatch")
	}
	if info.GetCancelRequested() && info.GetCancelRequestId() == id && state.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
		// Negative control on the same durable target, with a different batch job.
		other := recoveryID(job+"-unrelated", x)
		won, rejected := recoveryOutcome(other, info.GetCancelRequestId(), true, state.GetStatus())
		if won || rejected == nil { return false, fmt.Errorf("accepted unrelated operation") }
		fmt.Printf("recovery-rejected %s %s/%s %s\n", req.Namespace, x.WorkflowId, x.RunId, other)
	}
	return recoveryOutcome(id, info.GetCancelRequestId(), info.GetCancelRequested(), state.GetStatus())
}

func recoveryOutcome(id, winner string, requested bool, status enumspb.WorkflowExecutionStatus) (bool, error) {
	if requested {
		if winner != id {
			return false, serviceerror.NewFailedPrecondition("another operation owns cancellation")
		}
		return true, nil
	}
	if status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return false, serviceerror.NewFailedPrecondition("unrelated closure")
	}
	return false, nil
}
