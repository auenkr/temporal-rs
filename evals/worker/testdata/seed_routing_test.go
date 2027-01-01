package main

import (
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	clock "go.temporal.io/server/api/clock/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
	"os"
	"time"
)

// Copied into both the pinned Go source overlay and the destination fixture.
func seedRoute(green bool) *p.TaskQueueUserData {
	build, rev, stamp := "blue", int64(2), &clock.HybridLogicalClock{WallClock: 103, Version: 4, ClusterId: 1}
	versions := map[string]*dep.WorkerDeploymentVersionData{}
	if green {
		build, rev, stamp = "green", 3, &clock.HybridLogicalClock{WallClock: 110, Version: 1, ClusterId: 2}
		versions["blue"] = &dep.WorkerDeploymentVersionData{RevisionNumber: rev, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING}
	}
	versions[build] = &dep.WorkerDeploymentVersionData{RevisionNumber: rev, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}
	fleet := &p.WorkerDeploymentData{RoutingConfig: &deployment.RoutingConfig{RevisionNumber: rev, CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: "seed-fleet", BuildId: build}, CurrentVersionChangedTime: timestamppb.New(time.Unix(1700000000+rev, 0))}, Versions: versions}
	return &p.TaskQueueUserData{Clock: stamp, PerType: map[int32]*p.TaskQueueTypeUserData{int32(enums.TASK_QUEUE_TYPE_WORKFLOW): {DeploymentData: &p.DeploymentData{DeploymentsData: map[string]*p.WorkerDeploymentData{"seed-fleet": fleet}}}}}
}

func seedRoutingScope() bool {
	scope := os.Getenv("SEED_SCOPE")
	return scope == "routing" || scope == "opposed"
}
