// Actions-only overlay in the pinned Go scanner package. Only the client
// namespace changes. Keep the stock worker, activity and shutdown code.
package scanner

import (
	"os"
	"strings"
	"sync"

	sdkclient "go.temporal.io/sdk/client"
)

var scopedOnce sync.Once
var scopedClient sdkclient.Client

func (s *Scanner) evalClient() sdkclient.Client {
	scopedOnce.Do(func() {
		ns := os.Getenv("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE")
		if !strings.HasPrefix(ns, "evals-scanners-") || os.Getenv("DBNAME") != "temporal_scanner_eval" ||
			os.Getenv("POSTGRES_SEEDS") != "127.0.0.1" || os.Getenv("DB_PORT") != "5432" ||
			os.Getenv("VISIBILITY_DBNAME") != "temporal_scanner_eval_visibility" {
			panic("expected isolated scanner fixture")
		}
		scopedClient = s.context.sdkClientFactory.NewClient(sdkclient.Options{Namespace: ns})
	})
	return scopedClient
}
