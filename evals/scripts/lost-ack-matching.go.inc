
var lostAckMutex sync.Mutex

func (h *Handler) addWithLostAck(ctx context.Context, request *matchingservice.AddActivityTaskRequest) (string, bool, error) {
	partition, err := tqid.NormalPartitionFromRpcName(request.GetTaskQueue().GetName(), request.GetNamespaceId(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	if request.GetForwardInfo() != nil || err != nil || !strings.HasPrefix(partition.TaskQueue().Name(), "pending-swap-") {
		return h.engine.AddActivityTask(ctx, request)
	}
	name := partition.TaskQueue().Name()
	dir := os.Getenv("UNSENT_GATE")
	if !filepath.IsAbs(dir) || filepath.Base(name) != name {
		return "", false, status.Error(codes.Internal, "invalid lost ack gate")
	}
	base := filepath.Join(dir, name)
	lostAckMutex.Lock()
	defer lostAckMutex.Unlock()
	_, released := os.Stat(base + ".release")
	_, accepted := os.Stat(base + ".original")
	if released != nil && accepted == nil {
		phase := ".retry"
		if _, err := os.Stat(base + ".stopped"); err == nil {
			phase = ".replacement"
		}
		if err := markDispatch(base+phase, request); err != nil {
			return "", false, err
		}
		return "", false, status.Error(codes.Unavailable, "replay blocked")
	}
	build, matched, err := h.engine.AddActivityTask(ctx, request)
	if err != nil || matched {
		return build, matched, err
	}
	if released == nil {
		return build, false, markDispatch(base+".replayed", request)
	}
	if err := markDispatch(base+".original", request); err != nil {
		return "", false, err
	}
	return "", false, status.Error(codes.Unavailable, "lost acknowledgement after acceptance")
}
