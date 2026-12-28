// Appended to the existing interop test overlay only in the disposable runner.
type gapState struct {
	Loaded []int64 `json:"loaded_ids"`
	Read   int64   `json:"read_level"`
	Ack    int64   `json:"ack_level"`
}

func gapReader(q *interopQueue, owner interopOwner, finishSecond bool) gapState {
	if o, ok := owner.(*rustInteropOwner); ok {
		response, err := o.call(map[string]any{"op": "fifo_gap", "finish_second": finishSecond})
		q.NoError(err)
		return response.gapState
	}
	o := owner.(*goInteropOwner)
	if finishSecond {
		o.mu.Lock()
		task := o.tasks[1]
		o.tasks = slices.Delete(o.tasks, 1, 2)
		o.mu.Unlock()
		q.EqualValues(2, task.event.TaskId)
		task.finish(nil)
	}
	var state gapState
	state.Read, state.Ack = o.manager.(*priBacklogManagerImpl).subqueues[0].getLevels()
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, task := range o.tasks {
		state.Loaded = append(state.Loaded, task.event.TaskId)
	}
	return state
}

func TestPostgresFIFOGap(t *testing.T) {
	db := setUpInteropDatabase(t, "postgresql")
	for _, pair := range [][2]ownerKind{{goOwner, rustOwner}, {rustOwner, goOwner}} {
		from, to := pair[0], pair[1]
		t.Run(string(from)+"-"+string(to), func(t *testing.T) {
			q := newInteropQueue(t, db, false)
			store := q.taskManager()
			ctx := t.Context()
			queue := UnversionedQueueKey(q.partition()).PersistenceName()
			kind := enumspb.TASK_QUEUE_TYPE_WORKFLOW
			var original []*persistencespb.AllocatedTaskInfo
			check := func(phase string, lease, watermark int64, count int) {
				q.eventually(phase, func() bool {
					meta, err := store.GetTaskQueue(ctx, &persistence.GetTaskQueueRequest{
						NamespaceID: q.namespaceID, TaskQueue: queue, TaskType: kind,
					})
					q.NoError(err)
					q.Equal(lease, meta.RangeID)
					info := meta.TaskQueueInfo
					q.Len(info.Subqueues, 1)
					rows, err := store.GetTasks(ctx, &persistence.GetTasksRequest{
						NamespaceID: q.namespaceID, TaskQueue: queue, TaskType: kind,
						InclusiveMinTaskID: 1, ExclusiveMaxTaskID: 1 << 62, PageSize: 10,
					})
					q.NoError(err)
					if info.AckLevel != watermark || info.Subqueues[0].AckLevel != watermark || len(rows.Tasks) != count {
						return false
					}
					if original == nil {
						original = rows.Tasks
					}
					for i, row := range rows.Tasks {
						q.EqualValues(i+1, row.TaskId)
						q.EqualValues(i+1, row.Data.ScheduledEventId)
						q.True(proto.Equal(original[i], row))
					}
					return true
				})
				t.Logf("GAP %s-%s phase=%s lease=%d watermark=%d rows=%d", from, to, phase, lease, watermark, count)
			}
			first := q.start(from)
			for id := int64(1); id <= 2; id++ {
				info := &persistencespb.TaskInfo{NamespaceId: q.namespaceID, WorkflowId: fmt.Sprintf("synthetic-%d", id),
					RunId: uuid.NewString(), ScheduledEventId: id, CreateTime: timestamppb.Now(), ExpiryTime: timestamppb.New(time.Now().Add(time.Hour))}
				errs := first.spool([]*persistencespb.TaskInfo{info})
				q.Len(errs, 1)
				q.NoError(errs[0])
			}
			q.eventually("initial load", func() bool {
				return slices.Equal(gapReader(q, first, false).Loaded, []int64{1, 2})
			})
			check("written", 1, 0, 2)
			state := gapReader(q, first, true)
			q.Equal([]int64{1}, state.Loaded)
			q.Zero(state.Ack)
			q.NoError(first.stop())
			check("stopped-after-2", 1, 0, 2)
			next := q.start(to)
			q.eventually("reloaded both IDs and scanned old range", func() bool {
				s := gapReader(q, next, false)
				return s.Read == 100000 && s.Ack == 0 && slices.Equal(s.Loaded, []int64{1, 2})
			})
			check("reloaded", 2, 0, 2)
			for i := range 2 {
				finished, err := next.finish(1)
				q.NoError(err)
				q.Len(finished, 1)
				q.True(proto.Equal(original[i], finished[0]))
				if i == 0 {
					state = gapReader(q, next, false)
					q.Equal([]int64{2}, state.Loaded)
					q.EqualValues(1, state.Ack)
					check("after-1", 2, 1, 2)
				}
			}
			check("drained", 2, 100000, 0)
			q.NoError(next.stop())
			check("final", 2, 100000, 0)
		})
	}
}
