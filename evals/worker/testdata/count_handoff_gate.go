// Compiled into the disposable Go Frontend after visibility returns a count.
package frontend

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func holdCountReply(ctx context.Context, ns, query string, count int64) error {
	dir := os.Getenv("COUNT_GATE")
	if dir == "" || ns != os.Getenv("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE") {
		return nil
	}
	armed, err := os.ReadFile(filepath.Join(dir, "query"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if string(armed) != query {
		return nil
	}
	record := []byte(fmt.Sprintf("%s\n%s\n%d", ns, query, count))
	// Only the first read is held. A third read fails the probe.
	for _, phase := range []string{"held", "retried", "extra"} {
		file, err := os.OpenFile(filepath.Join(dir, phase), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		_, err = file.Write(record)
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if phase == "retried" {
			return nil
		}
		if phase == "held" {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(30 * time.Second):
				return fmt.Errorf("count gate timed out")
			}
		}
	}
	return fmt.Errorf("unexpected extra count")
}
