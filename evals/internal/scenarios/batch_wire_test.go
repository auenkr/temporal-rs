package scenarios

import (
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	batchspb "go.temporal.io/server/api/batch/v1"
)

// Reference cases for the frontend's batch decoder. These exercise the pinned
// SDK itself, including the per-payload error prefix.
func TestBatchEncodingErrors(t *testing.T) {
	for _, tc := range []struct {
		metadata map[string][]byte
		want     string
	}{
		{nil, "payload item 0: metadata is not set"},
		{map[string][]byte{"messageType": []byte("batch")}, "payload item 0: payload encoding metadata is not set"},
		{map[string][]byte{"encoding": []byte("other")}, "payload item 0: encoding other: payload encoding is not supported"},
		{map[string][]byte{"encoding": []byte("binary/plain")}, "payload item 0: type *batch.BatchOperationInput: type is not *[]byte"},
	} {
		values := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Metadata: tc.metadata}}}
		err := converter.GetDefaultDataConverter().FromPayloads(values, &batchspb.BatchOperationInput{})
		if err == nil || err.Error() != tc.want {
			t.Errorf("metadata %v: got %v, want %s", tc.metadata, err, tc.want)
		}
	}
}
