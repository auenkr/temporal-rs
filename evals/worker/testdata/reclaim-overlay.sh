# Run from the pinned Go checkout. Keep the regular Go controls unchanged.
set -euo pipefail
cd service/worker
overlay() {
  local src=$1 dst="$RUNNER_TEMP/${1//\//-}"
  shift
  sed "$@" "$src" > "$dst"
  jq --arg src "$PWD/$src" --arg dst "$dst" '.Replace[$src] = $dst' "$RUNNER_TEMP/live.json" > "$RUNNER_TEMP/next.json"
  mv "$RUNNER_TEMP/next.json" "$RUNNER_TEMP/live.json"
}

# In private mode register only the pinned deletion component on one queue.
overlay worker.go '/^import (/a\ "os"; "fmt"
 /sdkClient := wm.sdkClientFactory.GetSystemClient()/a\
 if q := os.Getenv("EVAL_RECLAIM_QUEUE"); q != "" {\
   defaultWorkerOptions.Identity = fmt.Sprintf("go-reclaim-%d", os.Getpid())\
   w := wm.sdkClientFactory.NewWorker(sdkClient, q, defaultWorkerOptions)\
   for _, wc := range wm.workerComponents {\
     if o := wc.DedicatedActivityWorkerOptions(); o != nil && o.TaskQueue == primitives.DeleteNamespaceActivityTQ {\
       wc.RegisterWorkflow(w); wc.RegisterActivities(w); wm.workers = []sdkworker.Worker{w}\
       if err := w.Start(); err != nil { panic(err) }; return\
     }\
   }; panic("no deletion component")\
 }'
overlay service.go '/^import (/a\ "os"
 /s.startScanner()/i\ if os.Getenv("EVAL_RECLAIM_QUEUE") == "" {
 /s.workerManager.Start()/i\ } ; s.workerManager.Start(); if os.Getenv("EVAL_RECLAIM_QUEUE") == "" {
 /s.workerManager.Start()/d
 /s.perNamespaceWorkerManager.Start(/,/^\s*)$/ { /^\s*)$/a\ }
 }
 /s.scanner.Stop()/i\ if os.Getenv("EVAL_RECLAIM_QUEUE") == "" {
 /s.perNamespaceWorkerManager.Stop()/a\ }'
for family in deleteexecutions reclaimresources; do
  overlay "deletenamespace/$family/workflow.go" '/^import (/a\ "strings"
 s/ctx = workflow.WithTaskQueue(ctx, primitives.DeleteNamespaceActivityTQ)/queue := primitives.DeleteNamespaceActivityTQ; if q := workflow.GetInfo(ctx).TaskQueueName; strings.HasPrefix(q, "evals-reclaim-evals-") { queue = q }; ctx = workflow.WithTaskQueue(ctx, queue)/'
done

# Block at the next iteration. The unmodified Go ticker must publish the
# previous result before the harness kills this process.
overlay deletenamespace/deleteexecutions/activities.go '/^import (/a\ "os"
 /_, err = a.historyClient.DeleteWorkflowExecution(ctx/i\ if params.ListPageSize == 6 { fmt.Println("reclaim-request", execution.Execution.WorkflowId, execution.Execution.RunId) }
 /result.SuccessCount++/a\ if len(params.NextPageToken) > 0 && os.Getenv("EVAL_RECLAIM_PAUSE") == "before" { fmt.Println("reclaim-before-heartbeat"); <-ctx.Done(); return result, ctx.Err() }
 /for _, execution := range resp.Executions {/a\ if result.SuccessCount == 1 && os.Getenv("EVAL_RECLAIM_PAUSE") == "1" { <-ctx.Done(); return result, ctx.Err() }'
