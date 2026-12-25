// Overlaid into the task queue scavenger, which otherwise looks once a minute whether it is done.
package taskqueue

import "time"

func init() {
	executorPollInterval = 200 * time.Millisecond
}
