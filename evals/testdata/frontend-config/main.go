package main

import (
	"fmt"
	"os"

	wci "go.temporal.io/auto-scaled-workers/wci/client"
	provider "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/protobuf/proto"
)

func main() {
	for _, key := range []string{string(dynamicconfig.WorkerCommandsEnabled.Key()), string(dynamicconfig.WorkflowRulesAPIsEnabled.Key())} {
		fmt.Printf("\n%s:\n  - value: true\n    constraints:\n      namespace: commands-enabled\n  - value: false\n    constraints:\n      namespace: commands-disabled\n", key)
	}
	fixture := provider.TestInvokeComputeProviderValidComputeProvider()
	data, err := proto.Marshal(fixture)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(os.Getenv("CONFIG_PROVIDER"), data, 0600); err != nil {
		panic(err)
	}
	fmt.Printf("\n%s:\n  - value: true\n%s:\n  - value: [%q]\n", wci.WorkerControllerEnabled.Key(), wci.WorkerControllerEnabledComputeProviders.Key(), fixture.GetType())
	fmt.Printf("%s:\n  - value: true\n", dynamicconfig.SendRawHistoryBetweenInternalServices.Key())
}
