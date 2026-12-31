package elasticsearch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/olivere/elastic/v7"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/future"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.uber.org/mock/gomock"
)

func (s *processorSuite) TestAckParity() {
	raw, err := os.ReadFile(os.Getenv("ACK_INPUT"))
	s.Require().NoError(err)
	var cases []struct {
		Name     string
		Requests [][2]string
		Response *elastic.BulkResponse
	}
	s.Require().NoError(json.Unmarshal(raw, &cases))
	out, err := os.Create(os.Getenv("ACK_OUTPUT"))
	s.Require().NoError(err)
	defer out.Close()
	p := s.esProcessor
	p.metricsHandler = metrics.NoopMetricsHandler
	p.logger = log.NewNoopLogger()
	mock := NewMockProcessor(s.controller)
	store := VisibilityStore{processor: mock, processorAckTimeout: dynamicconfig.GetDurationPropertyFn(time.Second)}
	var batch []elastic.BulkableRequest
	s.mockBulkProcessor.EXPECT().Add(gomock.Any()).AnyTimes().Do(func(r *client.BulkableRequest) {
		if r.Doc == nil {
			batch = append(batch, elastic.NewBulkDeleteRequest().Index(testIndex).Id(r.ID))
		} else {
			batch = append(batch, elastic.NewBulkIndexRequest().Index(testIndex).Id(r.ID).Doc(r.Doc))
		}
	})
	for _, tc := range cases {
		batch = nil
		var waiters []*future.FutureImpl[bool]
		for _, pair := range tc.Requests {
			id, key := pair[0], pair[1]
			r := &client.BulkableRequest{ID: id, Index: testIndex}
			if key == "" {
				key = id
				r.RequestType = client.BulkableRequestTypeDelete
			} else {
				r.Doc = map[string]any{sadefs.VisibilityTaskKey: key}
			}
			waiters = append(waiters, p.Add(r, key))
		}
		var failure error
		if tc.Response == nil {
			failure = errors.New("transport failed")
		}
		p.bulkAfterAction(0, batch, tc.Response, failure)
		s.Require().Zero(p.mapToAckFuture.Len())
		fmt.Fprintln(out, tc.Name, len(batch))
		for i, waiter := range waiters {
			mock.EXPECT().Add(gomock.Any(), gomock.Any()).Return(waiter)
			err := store.AddBulkRequestAndWait(context.Background(), &client.BulkableRequest{}, tc.Requests[i][1])
			if err == nil {
				fmt.Fprintln(out, i, "ACK")
			} else {
				s.Require().ErrorAs(err, new(*serviceerror.Unavailable))
				fmt.Fprintln(out, i, "Unavailable", err.Error())
			}
		}
	}
	batch = nil
	request := &client.BulkableRequest{ID: "late", RequestType: client.BulkableRequestTypeDelete}
	first := p.Add(request, "late")
	mock.EXPECT().Add(request, "late").Return(first)
	store.processorAckTimeout = dynamicconfig.GetDurationPropertyFn(time.Millisecond)
	err = store.AddBulkRequestAndWait(context.Background(), request, "late")
	s.Require().ErrorAs(err, new(*persistence.TimeoutError))
	fmt.Fprintln(out, "timeout", err.Error())
	second := p.Add(request, "late")
	s.Require().Same(first, second)
	p.bulkAfterAction(0, batch, &elastic.BulkResponse{Items: []map[string]*elastic.BulkResponseItem{
		{"delete": {Id: "late", Status: 200}},
	}}, nil)
	mock.EXPECT().Add(request, "late").Return(second)
	s.Require().NoError(store.AddBulkRequestAndWait(context.Background(), request, "late"))
	fmt.Fprintln(out, "late", len(batch), "ACK")
}
