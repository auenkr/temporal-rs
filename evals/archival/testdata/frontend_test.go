package frontend

import (
	"context"
	"os"
	"path/filepath"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/archiver/filestore"
	"go.temporal.io/server/common/config"
	dc "go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

func (s *WorkflowHandlerSuite) TestRustArchivedReads() {
	dir := os.Getenv("ARCHIVE_DIR")
	s.Require().NotEmpty(dir)
	uri := "file://" + filepath.Join(dir, "task")
	store, err := filestore.NewHistoryArchiver(nil, nil, nil, &config.FilestoreArchiver{FileMode: "0600", DirMode: "0700"})
	s.Require().NoError(err)
	entry := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: "test-namespace"}, &persistencespb.NamespaceConfig{HistoryArchivalUri: uri}, "")
	wh := s.getWorkflowHandler(s.newConfig())
	var token []byte
	for _, name := range []string{"first", "next", "skip", "disabled", "live", "unavailable", "current"} {
		execution := &commonpb.WorkflowExecution{WorkflowId: "workflow-id", RunId: "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b"}
		if name == "current" {
			execution.RunId = ""
		}
		req := &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: "test-namespace", Execution: execution, MaximumPageSize: 2, SkipArchival: name == "skip"}
		if name == "next" {
			req.NextPageToken = token
		}
		s.mockNamespaceCache.EXPECT().GetNamespaceID(namespace.Name(req.Namespace)).Return(namespace.ID("test-namespace-id"), nil)
		if !req.SkipArchival {
			settings := archiver.NewArchivalConfig("enabled", dc.GetStringPropertyFn("enabled"), dc.GetBoolPropertyFn(name != "disabled"), "disabled", uri)
			s.mockArchivalMetadata.EXPECT().GetHistoryConfig().Return(settings)
			if execution.RunId != "" {
				var probe error = serviceerror.NewNotFound("missing")
				if name == "live" {
					probe = nil
				} else if name == "unavailable" {
					probe = serviceerror.NewUnavailable("retry")
				}
				s.mockHistoryClient.EXPECT().GetMutableState(gomock.Any(), gomock.Any()).Return(nil, probe)
			}
		}
		archived := name == "first" || name == "next"
		if archived {
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(entry, nil)
			s.mockArchiverProvider.EXPECT().GetHistoryArchiver("file").Return(store, nil)
		} else {
			live := &workflowservice.GetWorkflowExecutionHistoryResponse{NextPageToken: []byte("live")}
			s.mockHistoryClient.EXPECT().GetWorkflowExecutionHistory(gomock.Any(), gomock.Any()).Return(&historyservice.GetWorkflowExecutionHistoryResponse{Response: live}, nil)
		}
		resp, err := wh.GetWorkflowExecutionHistory(context.Background(), req)
		s.Require().NoError(err)
		s.Equal(archived, resp.Archived)
		s.Equal(name == "first", resp.PropagatedNexusSerializationContext != nil)
		token = resp.NextPageToken
		data, err := proto.Marshal(resp)
		s.Require().NoError(err)
		s.Require().NoError(os.WriteFile(filepath.Join(dir, name+".pb"), data, 0600))
	}
}
