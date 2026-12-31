package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const gatewayHistoryNamespace = "gateway-pagination"

type gatewayHistoryRun struct {
	id, run string
	events  []*historypb.HistoryEvent
}

func (r *gatewayHistoryRun) checkSDK(ctx context.Context, sdk client.Client) error {
	for _, filter := range []enums.HistoryEventFilterType{enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT} {
		iter := sdk.GetWorkflowHistory(ctx, r.id, r.run, false, filter)
		var events []*historypb.HistoryEvent
		for iter.HasNext() {
			event, err := iter.Next()
			if err != nil {
				return err
			}
			events = append(events, event)
		}
		if filter == enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT {
			if len(events) != 1 || !proto.Equal(events[0], r.events[len(r.events)-1]) {
				return errors.New("SDK close-only history differs from final event")
			}
			continue
		}
		signals := 0
		for i, event := range events {
			if event.EventId != int64(i+1) {
				return fmt.Errorf("noncontiguous SDK event %d at %d", event.EventId, i)
			}
			if a := event.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
				if a.SignalName != fmt.Sprintf("signal-%d", signals) {
					return fmt.Errorf("unexpected signal %q at %d", a.SignalName, signals)
				}
				signals++
			}
		}
		if signals != 7 || events[0].GetWorkflowExecutionStartedEventAttributes() == nil || events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("unexpected SDK history events=%d signals=%d", len(events), signals)
		}
		if r.events == nil {
			r.events = events
		} else if !proto.Equal(&historypb.History{Events: r.events}, &historypb.History{Events: events}) {
			return errors.New("SDK history changed after Frontend swap")
		}
	}
	return nil
}

func (r *gatewayHistoryRun) page(ctx context.Context, token []byte, closeOnly bool) (*wf.GetWorkflowExecutionHistoryResponse, error) {
	return r.fetch(ctx, token, closeOnly, "")
}

func (r *gatewayHistoryRun) fetch(ctx context.Context, token []byte, closeOnly bool, wait string) (*wf.GetWorkflowExecutionHistoryResponse, error) {
	return r.fetchTimed(ctx, token, closeOnly, wait, "")
}

func (r *gatewayHistoryRun) fetchTimed(ctx context.Context, token []byte, closeOnly bool, wait, timeout string) (*wf.GetWorkflowExecutionHistoryResponse, error) {
	filter := "HISTORY_EVENT_FILTER_TYPE_ALL_EVENT"
	if closeOnly {
		filter = "HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT"
	}
	params := url.Values{
		"execution.runId":        {r.run},
		"historyEventFilterType": {filter},
		"maximumPageSize":        {"2"},
		"noPayloadShorthand":     {""},
	}
	if wait != "" {
		params.Set("waitNewEvent", wait)
	}
	if wait == "true" {
		params.Set("maximumPageSize", "100")
	}
	if len(token) > 0 {
		params.Set("nextPageToken", base64.StdEncoding.EncodeToString(token))
	}
	path := "http://127.0.0.1:7243/api/v1/namespaces/" + gatewayHistoryNamespace + "/workflows/" + r.id + "/history?"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	httpClient := http.DefaultClient
	if timeout != "" {
		req.Header.Set("Grpc-Timeout", timeout)
	}
	if wait == "true" || closeOnly {
		// A fresh connection prevents transparent retries on a reused socket.
		httpClient = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		var failure *url.Error
		if errors.As(err, &failure) {
			failure.URL = req.URL.Path
		}
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("history filter %s: %s %.256s", filter, resp.Status, body)
	}
	page := new(wf.GetWorkflowExecutionHistoryResponse)
	if err := protojson.Unmarshal(body, page); err != nil {
		return nil, fmt.Errorf("decode full history: %w", err)
	}
	if len(page.RawHistory) != 0 || page.Archived {
		return nil, errors.New("expected live structured history")
	}
	return page, nil
}

func (r *gatewayHistoryRun) checkClose(ctx context.Context) error {
	page, err := r.page(ctx, nil, true)
	if err != nil {
		return err
	}
	events := page.GetHistory().GetEvents()
	if len(page.NextPageToken) != 0 || len(events) != 1 || !proto.Equal(events[0], r.events[len(r.events)-1]) {
		return errors.New("HTTP close-only history differs from SDK")
	}
	return nil
}

// Reuse the original page verbatim. Only its opaque continuation goes to the successor.
func (r *gatewayHistoryRun) traverse(ctx context.Context, label string, first *wf.GetWorkflowExecutionHistoryResponse) error {
	page := first
	seen := map[string]bool{}
	offset := 0
	var counts []int
	for {
		events := page.GetHistory().GetEvents()
		counts = append(counts, len(events))
		for _, event := range events {
			if offset >= len(r.events) || !proto.Equal(event, r.events[offset]) {
				return fmt.Errorf("%s HTTP event %d differs from SDK at offset %d", label, event.EventId, offset)
			}
			offset++
		}
		token := page.NextPageToken
		if len(token) == 0 {
			break
		}
		if seen[string(token)] || len(counts) > len(r.events)+1 {
			return fmt.Errorf("%s repeated cursor or excessive pages", label)
		}
		seen[string(token)] = true
		fmt.Printf("gateway-history %s request-page=%d cursor-sha256=%x\n", label, len(counts)+1, sha256.Sum256(token))
		next, err := r.page(ctx, token, false)
		if err != nil {
			return err
		}
		page = next
	}
	if offset != len(r.events) || len(counts) < 2 {
		return fmt.Errorf("%s incomplete traversal counts=%v events=%d", label, counts, len(r.events))
	}
	fmt.Printf("gateway-history %s pages=%v events=%d SDK-equal=true terminal=true\n", label, counts, offset)
	return nil
}

func gatewayHistorySwap(ctx context.Context, services *cluster.Cluster, original string, open bool) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("EVALS_SCENARIO") != "frontend_gateway" {
		return errors.New("gateway history requires isolated Actions storage")
	}
	successor := cluster.Rust
	if original == cluster.Rust {
		successor = cluster.Go
	}
	before := services.PIDs()
	if before["worker"] != 0 {
		return errors.New("unexpected system Worker")
	}
	history := getenv("HISTORY_IMPL", cluster.Go)
	if history != cluster.Go && history != cluster.Rust {
		return errors.New("unexpected History implementation")
	}
	matching := cluster.Go
	if os.Getenv("GATEWAY_QUERY_PEER") == "true" {
		matching = getenv("MATCHING_IMPL", cluster.Go)
		if matching != cluster.Go && matching != cluster.Rust {
			return errors.New("unexpected Matching implementation")
		}
	}
	checkPeers := func(pids map[string]int) error {
		if _, err := verifiedExecutable(pids["history"], history); err != nil {
			return err
		}
		_, err := verifiedExecutable(pids["matching"], matching)
		return err
	}
	if err := checkPeers(before); err != nil {
		return err
	}
	fmt.Printf("gateway-history fixed-history=%s pid=%d matching=%s pid=%d open=%t\n", history, before["history"], matching, before["matching"], open)
	config, err := filepath.Abs("config/frontend-gateway.yaml")
	if err != nil {
		return err
	}
	swap := func(impl string) error {
		old := services.PIDs()["frontend"]
		if err := services.GatewayFrontendAs(ctx, impl, config, false, ""); err != nil {
			return err
		}
		now := services.PIDs()
		if now["frontend"] == old || now["history"] != before["history"] || now["matching"] != before["matching"] || now["worker"] != 0 {
			return errors.New("unexpected gateway replacement process set")
		}
		if _, err := verifiedExecutable(now["frontend"], impl); err != nil {
			return err
		}
		if err := checkPeers(now); err != nil {
			return err
		}
		fmt.Printf("gateway-history frontend=%s old=%d new=%d history=%d matching=%d\n", impl, old, now["frontend"], now["history"], now["matching"])
		return nil
	}
	options := client.Options{HostPort: cluster.FrontendAddress, Namespace: gatewayHistoryNamespace}
	sdk, err := client.DialContext(ctx, options)
	if err != nil {
		return err
	}
	defer sdk.Close()
	ready, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	for {
		if _, err := sdk.CountWorkflow(ready, &wf.CountWorkflowExecutionsRequest{Namespace: gatewayHistoryNamespace}); err == nil {
			break
		} else if ready.Err() != nil {
			return fmt.Errorf("gateway namespace readiness: %w", err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	id := uuid.NewString()
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "gateway-" + id}, "GatewayHistory")
	if err != nil {
		return err
	}
	r := gatewayHistoryRun{id: id, run: run.GetRunID()}
	if os.Getenv("GATEWAY_QUERY_PEER") == "true" {
		if err := stalledGatewayQuery(ctx, sdk, options, original, nil); err != nil {
			return err
		}
		// The synthetic peer replaces History. Run it only in the baseline.
		if history != cluster.Go || matching != cluster.Go {
			return checkPeers(services.PIDs())
		}
		return gatewayQueryPeer(ctx, services, r, original)
	}
	if open {
		if err := r.pollAcrossSwap(ctx, sdk, options, original, successor, swap); err != nil {
			return err
		}
		if os.Getenv("GATEWAY_STICKY_CLEANUP") == "true" {
			peer, err := client.DialContext(ctx, options)
			if err != nil {
				return err
			}
			defer peer.Close()
			if os.Getenv("GATEWAY_STICKY_REASSIGN") == "true" {
				return gatewayReassign(ctx, peer, func() error {
					return stalledGatewayQuery(ctx, peer, options, original, services)
				})
			}
			return stalledGatewayQuery(ctx, peer, options, original, services)
		}
		return nil
	}
	for i := 0; i < 7; i++ {
		if err := sdk.SignalWorkflow(ctx, id, r.run, fmt.Sprintf("signal-%d", i), i); err != nil {
			return err
		}
	}
	if err := sdk.TerminateWorkflow(ctx, id, r.run, "gateway history fixture"); err != nil {
		return err
	}
	if err := r.checkSDK(ctx, sdk); err != nil {
		return err
	}
	if err := r.checkClose(ctx); err != nil {
		return err
	}
	first, err := r.page(ctx, nil, false)
	if err != nil {
		return err
	}
	if len(first.NextPageToken) == 0 || len(first.GetHistory().GetEvents()) == 0 || len(first.GetHistory().GetEvents()) >= len(r.events) {
		return errors.New("first history page must have events and a continuation")
	}
	saved := bytes.Clone(first.NextPageToken)
	if err := r.traverse(ctx, original+"-control", first); err != nil {
		return err
	}
	if err := swap(successor); err != nil {
		return err
	}
	if !bytes.Equal(first.NextPageToken, saved) {
		return errors.New("saved continuation changed")
	}
	if err := r.traverse(ctx, original+"-to-"+successor, first); err != nil {
		return err
	}
	if err := r.checkClose(ctx); err != nil {
		return err
	}
	peer, err := client.DialContext(ctx, options)
	if err != nil {
		return err
	}
	defer peer.Close()
	if err := r.checkSDK(ctx, peer); err != nil {
		return err
	}
	fmt.Printf("gateway-history %s-to-%s run=%s SDK-before-after=true close-only=1 signals=7 saved-sha256=%x\n", original, successor, r.run, sha256.Sum256(saved))
	return swap(original)
}
