package workflow

import (
	"os"
	"path/filepath"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func (s *mutableStateSuite) TestCancellationEvidence() {
	dir := os.Getenv("CANCEL_EVIDENCE")
	s.Require().NotEmpty(dir)
	var previous *historypb.WorkflowExecutionCancelRequestedEventAttributes
	for _, id := range []string{"db5d38bb-8c98-5640-bb3d-b1819326096a", "other-caller"} {
		s.SetupSubTest()
		ms := s.mutableState
		event, err := ms.AddWorkflowExecutionCancelRequestedEvent(&historyservice.RequestCancelWorkflowExecutionRequest{
			CancelRequest: &workflowservice.RequestCancelWorkflowExecutionRequest{RequestId: id, Identity: "same", Reason: "same"},
		})
		s.Require().NoError(err)
		s.Require().Equal(id, ms.GetExecutionInfo().CancelRequestId)
		attrs := event.GetWorkflowExecutionCancelRequestedEventAttributes()
		s.Require().NotNil(attrs)
		s.Require().Empty(event.Links)
		if previous != nil {
			s.Require().True(proto.Equal(previous, attrs))
		}
		previous = attrs
		for kind, msg := range map[string]proto.Message{"info": ms.GetExecutionInfo(), "event": event} {
			data, err := proto.Marshal(msg)
			s.Require().NoError(err)
			s.Require().NoError(os.WriteFile(filepath.Join(dir, "go-"+kind+id), data, 0600))
		}
		if os.Getenv("READ_RUST") == "1" {
			read := func(kind string, msg proto.Message) {
				data, err := os.ReadFile(filepath.Join(dir, "rust-"+kind+id))
				s.Require().NoError(err)
				s.Require().NoError(proto.Unmarshal(data, msg))
			}
			info := &persistencespb.WorkflowExecutionInfo{}
			read("info", info)
			s.Require().True(info.CancelRequested)
			s.Require().Equal(id, info.CancelRequestId)
			read("event", event)
			s.Require().True(proto.Equal(attrs, event.GetWorkflowExecutionCancelRequestedEventAttributes()))
			s.Require().Empty(event.Links)
		}
		s.SetupSubTest()
		s.Require().NoError(s.mutableState.ApplyWorkflowExecutionCancelRequestedEvent(event))
		s.Require().True(s.mutableState.GetExecutionInfo().CancelRequested)
		s.Require().Empty(s.mutableState.GetExecutionInfo().CancelRequestId)
	}
}
