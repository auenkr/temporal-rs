package ecsprobe

import (
	"context"
	"encoding/json"
	"net/netip"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	cp "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// Fixture only. Match the Rust target and operation encoding. Never infer
// resolution from elapsed time or a capacity read.
func claimedUpdate(ctx context.Context, ns string, cfg cp.ComputeProviderConfig, size int32, send func() error) error {
	addr, err := netip.ParseAddrPort(os.Getenv("PG_CLAIMS"))
	if err != nil || !addr.Addr().IsLoopback() || os.Getenv("AWS_MAX_ATTEMPTS") != "1" || len(cfg) != 3 || cfg["region"] != "us-east-1" || cfg["cluster"] != "fixture" {
		return os.ErrInvalid
	}
	service, ok := any(cfg["service"]).(string)
	if !ok || (service != "example" && service != "independent") {
		return os.ErrInvalid
	}
	info := activity.GetInfo(ctx)
	operation, err := json.Marshal([]any{ns, info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID, size})
	if err != nil {
		return err
	}
	target := "us-east-1/fixture/" + service
	owner := uuid.NewString()
	exec := func(sql string, args ...any) (int64, error) {
		deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		db, err := pgx.Connect(deadline, "postgres://postgres@"+addr.String()+"/postgres?sslmode=disable")
		if err != nil {
			return 0, err
		}
		defer db.Close(deadline)
		tag, err := db.Exec(deadline, sql, args...)
		return tag.RowsAffected(), err
	}
	fail := func(msg string) error {
		return temporal.NewNonRetryableApplicationError(msg, "UpdateWorkerSetSizeFailed", nil)
	}
	rows, err := exec(`INSERT INTO eval_ecs_claims(target,owner,operation) VALUES ($1,$2,$3) ON CONFLICT(target) DO NOTHING`, target, owner, string(operation))
	if err != nil {
		return fail("claim storage unavailable")
	}
	if rows != 1 {
		return fail("dispatch blocked")
	}
	if err := send(); err != nil {
		return fail("unknown outcome")
	}
	rows, err = exec(`DELETE FROM eval_ecs_claims WHERE target=$1 AND owner=$2`, target, owner)
	if err != nil || rows != 1 {
		return fail("claim storage unavailable")
	}
	return nil
}
