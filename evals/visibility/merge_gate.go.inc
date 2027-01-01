// Actions-only synchronization before a page read or a DLQ deletion.
package dlq

import (
	"bytes"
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
	if id != 0 || os.Getenv("LOSE_ADD") == "1" {
		return nil
	}
	if attempt == 1 {
		return fmt.Errorf("fixture transient failure before delete RPC")
	}
	return waitAtGate(ctx, []byte("delete-0"))
}

// The worker retries the same activity after the successful response is lost.
// Keep that retry behind the gate until the next History owner is ready.
func beforeAdd(ctx context.Context, blob []byte) error {
	if os.Getenv("LOSE_ADD") != "1" {
		return nil
	}
	path := os.Getenv("VISIBILITY_GATE")
	original, err := os.ReadFile(path + ".lost")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(original, blob) {
		return nil
	}
	fmt.Printf("visibility replay activity attempt=%d\n", activity.GetInfo(ctx).Attempt)
	return waitAtGate(ctx, []byte("retry-add"))
}

func recordAdd(ctx context.Context, blob []byte, err error) error {
	if os.Getenv("BEFORE_DELETE") != "1" {
		return err
	}
	fmt.Printf("visibility AddTasks attempt=%d success=%t\n", activity.GetInfo(ctx).Attempt, err == nil)
	if err != nil || os.Getenv("LOSE_ADD") != "1" {
		return err
	}
	path := os.Getenv("VISIBILITY_GATE") + ".lost"
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if os.IsExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err = file.Write(blob); err != nil {
		return err
	}
	fmt.Println("visibility discarded committed AddTasks response")
	return fmt.Errorf("fixture lost AddTasks response")
}
