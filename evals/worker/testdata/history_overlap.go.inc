// One armed run per disposable owner. No client can release this barrier.
var overlapLocked, overlapPeer atomic.Bool

type overlapProbe struct {
    run, id string
    shard int32
    first bool
}

func (p overlapProbe) event(stage, winner string) {
    fmt.Printf("owner-probe %d %d %s %s %s %s\n",os.Getpid(),p.shard,p.run,p.id,stage,winner)
}
func (p overlapProbe) wait(ctx context.Context, flag *atomic.Bool) error {
    deadline := time.After(5*time.Second)
    for !flag.Load() {
        select {
        case <-ctx.Done():return ctx.Err()
        case <-deadline:return fmt.Errorf("owner overlap deadline")
        case <-time.After(time.Millisecond):
        }
    }
    return nil
}
