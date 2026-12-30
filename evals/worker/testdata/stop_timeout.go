// Overlaid into the pinned Go server, which does not pass this option of the SDK on.
package worker

import (
	"os"
	"strconv"
	"time"
)

func evalStopTimeout() time.Duration {
	seconds, _ := strconv.Atoi(os.Getenv("BATCH_STOP_TIMEOUT"))
	return time.Duration(seconds) * time.Second
}
