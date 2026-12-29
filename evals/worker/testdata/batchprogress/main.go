package main

import (
	"bufio"
	"fmt"
	"os"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/batcher"
)

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	for index := 0; scanner.Scan(); index++ {
		payload := &commonpb.Payload{
			Metadata: map[string][]byte{"encoding": []byte("json/plain")},
			Data:     scanner.Bytes(),
		}
		var progress batcher.HeartBeatDetails
		if err := sdk.PreferProtoDataConverter.FromPayload(payload, &progress); err != nil {
			fmt.Printf("checkpoint %d restart\n", index)
			continue
		}
		canonical, err := sdk.PreferProtoDataConverter.ToPayload(progress)
		if err != nil {
			panic(err)
		}
		fmt.Printf("checkpoint %d %s\n", index, canonical.Data)
	}
	if err := scanner.Err(); err != nil {
		panic(err)
	}
}
