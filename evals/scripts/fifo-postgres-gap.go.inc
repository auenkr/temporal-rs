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
	runPostgresFIFOGap(t, false)
}

func TestPostgresFIFOCrashGap(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	runPostgresFIFOGap(t, true)
}

func runPostgresFIFOGap(t *testing.T, crash bool) {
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
			written := func() { check("written", 1, 0, 2) }
			var dead *os.ProcessState
			if crash && from == goOwner {
				dead = crashGoGapOwner(q, written)
			} else {
				first := q.start(from)
				prepareGap(q, first, written)
				if crash {
					first.kill()
					dead = first.(*rustInteropOwner).process.ProcessState
				} else {
					q.NoError(first.stop())
				}
			}
			if crash {
				q.NotNil(dead)
				status := dead.Sys().(syscall.WaitStatus)
				q.True(status.Signaled())
				q.Equal(syscall.SIGKILL, status.Signal())
				t.Logf("SIGKILL confirmed %s-%s", from, to)
				check("killed-after-2", 1, 0, 2)
			} else {
				check("stopped-after-2", 1, 0, 2)
			}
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
					state := gapReader(q, next, false)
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

func prepareGap(q *interopQueue, first interopOwner, written func()) {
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
	written()
	state := gapReader(q, first, true)
	q.Equal([]int64{1}, state.Loaded)
	q.Zero(state.Ack)
}

type gapFixture struct {
	SQL *config.SQL
	Namespace, Queue string
}

// Only the parent creates and tears down PostgreSQL. The child owns the Go manager.
func TestPostgresFIFOGapOwner(t *testing.T) {
	if os.Getenv("FIFO_GAP_CHILD") != "1" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("runner child only")
	}
	in := json.NewDecoder(os.Stdin)
	out := json.NewEncoder(os.NewFile(3, "phases"))
	var fixture gapFixture
	require.NoError(t, in.Decode(&fixture))
	factory := sql.NewFactory(*fixture.SQL, resolver.NewNoopResolver(), "cluster", log.NewNoopLogger(),
		metrics.NoopMetricsHandler, serialization.NewSerializer())
	t.Cleanup(factory.Close)
	q := newInteropQueue(t, interopDatabase{fixture.SQL, factory}, false)
	q.namespaceID, q.name = fixture.Namespace, fixture.Queue
	var command string
	prepareGap(q, q.start(goOwner), func() {
		q.NoError(out.Encode("written"))
		q.NoError(in.Decode(&command))
		q.Equal("finish-2", command)
	})
	q.NoError(out.Encode("finished-2"))
	// Remain alive without calling Stop until the parent kills this test process.
	_ = in.Decode(&command)
	t.Fatal("unexpected release of first owner")
}

func crashGoGapOwner(q *interopQueue, written func()) *os.ProcessState {
	binary, err := os.Executable()
	q.NoError(err)
	cmd := exec.Command(binary, "-test.run=^TestPostgresFIFOGapOwner$", "-test.timeout=2m")
	cmd.Env = append(os.Environ(), "FIFO_GAP_CHILD=1")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	reader, writer, err := os.Pipe()
	q.NoError(err)
	defer reader.Close()
	defer writer.Close()
	cmd.ExtraFiles = []*os.File{writer}
	input, err := cmd.StdinPipe()
	q.NoError(err)
	defer input.Close()
	q.NoError(cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	q.NoError(writer.Close())
	q.NoError(reader.SetReadDeadline(time.Now().Add(90*time.Second)))
	out, in := json.NewEncoder(input), json.NewDecoder(reader)
	q.NoError(out.Encode(gapFixture{q.db.cfg, q.namespaceID, q.name}))
	var phase string
	q.NoError(in.Decode(&phase))
	q.Equal("written", phase)
	written()
	q.NoError(out.Encode("finish-2"))
	q.NoError(in.Decode(&phase))
	q.Equal("finished-2", phase)
	q.NoError(cmd.Process.Kill())
	q.Error(cmd.Wait())
	return cmd.ProcessState
}
