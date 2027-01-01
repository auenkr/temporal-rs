// Actions-only synchronization before a page read or a DLQ deletion.
package dlq

import (
	"context"
	"fmt"
	"go.temporal.io/sdk/activity"
	"os"
	"time"
)

func waitForReplacement(ctx context.Context, token []byte) error {
	if os.Getenv("BEFORE_DELETE") == "1" {
		return nil
	}
	return waitAtGate(ctx, token)
}

func waitAtGate(ctx context.Context, token []byte) error {
	path := os.Getenv("VISIBILITY_GATE")
	if path == "" || len(token) == 0 {
		return nil
	}
	if err := os.WriteFile(path+".waiting", token, 0600); err != nil {
		return err
	}
	for {
		if _, err := os.Stat(path + ".release"); err == nil {
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func beforeDelete(ctx context.Context, id int64) error {
	if os.Getenv("BEFORE_DELETE") != "1" {
		return nil
	}
	attempt := activity.GetInfo(ctx).Attempt
	fmt.Printf("visibility delete activity id=%d attempt=%d\n", id, attempt)
	if id != 0 {
		return nil
	}
	if attempt == 1 {
		return fmt.Errorf("fixture transient failure before delete RPC")
	}
	return waitAtGate(ctx, []byte("delete-0"))
}

func recordAdd(ctx context.Context, err error) {
	if os.Getenv("BEFORE_DELETE") == "1" {
		fmt.Printf("visibility AddTasks attempt=%d success=%t\n", activity.GetInfo(ctx).Attempt, err == nil)
	}
}
