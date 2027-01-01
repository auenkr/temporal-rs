// Actions-only synchronization immediately before the worker's second page read.
package dlq

import (
    "context"
    "os"
    "time"
)

func waitForReplacement(ctx context.Context, token []byte) error {
    path := os.Getenv("VISIBILITY_GATE")
    if path == "" || len(token) == 0 { return nil }
    if err := os.WriteFile(path+".waiting", token, 0600); err != nil { return err }
    for {
        if _,err:=os.Stat(path+".release");err==nil {return nil} else if !os.IsNotExist(err) {return err}
        select {
        case <-ctx.Done(): return ctx.Err()
        case <-time.After(50*time.Millisecond):
        }
    }
}
