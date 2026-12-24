package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"

	"github.com/google/uuid"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// OfficialSDK uses the same SDK worker and client binary for both Frontends.
func OfficialSDK() Scenario {
	return Scenario{Name: "official_sdk", Run: func(ctx context.Context, env *Env) error {
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_SDK_CLIENT"), "http://"+cluster.FrontendAddress, env.Namespace, "official-sdk-"+uuid.NewString())
		output, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("official Rust SDK: %w\n%s", err, output)
		}
		fmt.Print(string(output))
		return nil
	}}
}
