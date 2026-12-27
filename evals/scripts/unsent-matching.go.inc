
func rejectUnsent(request *matchingservice.AddActivityTaskRequest) error {
	partition, err := tqid.NormalPartitionFromRpcName(request.GetTaskQueue().GetName(), request.GetNamespaceId(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	if err != nil {
		return err
	}
	name := partition.TaskQueue().Name()
	if !strings.HasPrefix(name, "pending-swap-") || filepath.Base(name) != name {
		return nil
	}
	dir := os.Getenv("UNSENT_GATE")
	if dir == "" {
		return status.Error(codes.Internal, "missing unsent gate")
	}
	base := filepath.Join(dir, name)
	if _, err := os.Stat(base + ".release"); err == nil {
		return nil
	}
	phase := ".original"
	if _, err := os.Stat(base + ".stopped"); err == nil {
		phase = ".replacement"
	}
	if err := markDispatch(base+phase, request); err != nil {
		return err
	}
	return status.Error(codes.Unavailable, "standalone transfer barrier")
}

func markDispatch(path string, request *matchingservice.AddActivityTaskRequest) error {
	data, err := proto.Marshal(request)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), "dispatch-")
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	if err := file.Close(); err != nil {
		return err
	}
	if writeErr != nil {
		return writeErr
	}
	return os.Rename(file.Name(), path)
}
