package main

import (
	"bufio"
	"bytes"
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
		if index == 0 {
			// Isolate unused pad bits from the line breaks in the shared fixture.
			for _, token := range []string{"Mh==", `M\r\ng==`, "Mh="} {
				data := bytes.Replace(payload.Data, []byte("Mg=="), []byte(token), 1)
				if bytes.Equal(data, payload.Data) {
					panic("missing canonical token")
				}
				var resumed batcher.HeartBeatDetails
				payloadCopy := &commonpb.Payload{Metadata: payload.Metadata, Data: data}
				err := sdk.PreferProtoDataConverter.FromPayload(payloadCopy, &resumed)
				if token == "Mh=" {
					if err == nil {
						panic("accepted missing padding")
					}
					continue
				}
				if err != nil {
					panic(err)
				}
				out, err := sdk.PreferProtoDataConverter.ToPayload(resumed)
				if err != nil || !bytes.Equal(out.Data, canonical.Data) {
					panic("changed checkpoint after token decoding")
				}
			}
		}
		fmt.Printf("checkpoint %d %s\n", index, canonical.Data)
	}
	if err := scanner.Err(); err != nil {
		panic(err)
	}
}
