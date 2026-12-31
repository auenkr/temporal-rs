package cluster

import (
	"context"
	"fmt"
	"slices"

	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// ExpectSecondFrontend includes a fixture-owned listener in all subsequent
// health and membership barriers, including History departure and rejoin.
func (c *Cluster) ExpectSecondFrontend(ctx context.Context, address string) error {
	if address == "" || address == FrontendAddress || c.secondFrontend != "" {
		return fmt.Errorf("invalid second frontend %q", address)
	}
	c.secondFrontend = address
	return c.waitFor(ctx, c.probe)
}

func (c *Cluster) probeFrontendPair(ctx context.Context, historyUp bool) error {
	want := map[string][]string{
		"frontend": {FrontendAddress, c.secondFrontend},
		"matching": {health["matching"].address},
		"worker":   {health["worker"].address},
		"history":  nil,
	}
	slices.Sort(want["frontend"])
	if historyUp {
		want["history"] = []string{health["history"].address}
	}
	for _, address := range want["frontend"] {
		err := withConn(address, func(conn *grpc.ClientConn) error {
			response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: health["frontend"].name})
			if err != nil {
				return err
			}
			if response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
				return fmt.Errorf("health %s", response.GetStatus())
			}
			info, err := adminservice.NewAdminServiceClient(conn).DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
			if err != nil {
				return err
			}
			seen := make(map[string]bool)
			for _, ring := range info.GetMembershipInfo().GetRings() {
				role := ring.GetRole()
				expected, ok := want[role]
				if !ok {
					continue
				}
				var members []string
				for _, member := range ring.GetMembers() {
					members = append(members, member.GetIdentity())
				}
				slices.Sort(members)
				if seen[role] || int(ring.GetMemberCount()) != len(expected) || !slices.Equal(members, expected) {
					return fmt.Errorf("unexpected %s ring %v, want %v", role, ring, expected)
				}
				seen[role] = true
			}
			if len(seen) != len(want) {
				return fmt.Errorf("incomplete membership: %v", seen)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("frontend %s: %w", address, err)
		}
	}
	fmt.Printf("both frontends healthy and agree on membership %v\n", want)
	return nil
}

// WaitForFrontendPair checks the registered pair after replacing its external member.
func (c *Cluster) WaitForFrontendPair(ctx context.Context) error {
	if c.secondFrontend == "" {
		return fmt.Errorf("no second frontend registered")
	}
	return c.waitFor(ctx, c.probe)
}
