package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

type gatewayNamespacePage struct {
	Namespaces []struct {
		NamespaceInfo struct{ Name, ID string }
	}
	NextPageToken []byte
}

func gatewayPage(ctx context.Context, path, key, token string) (gatewayNamespacePage, error) {
	var page gatewayNamespacePage
	params := url.Values{"pageSize": {"1"}}
	if token != "" {
		params.Set(key, token)
	}
	request, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:7243"+path+"?"+params.Encode(), nil)
	if err != nil {
		return page, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return page, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return page, fmt.Errorf("namespace page: %s", response.Status)
	}
	err = json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&page)
	return page, err
}

func gatewayPages(ctx context.Context, impl string, check func(string, string, string) error) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return errors.New("gateway pages require disposable Actions storage")
	}
	conn, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: "temporal-system"})
	if err != nil {
		return err
	}
	defer conn.Close()
	service := conn.WorkflowService()
	const sample = "gateway-pagination"
	all, err := service.ListNamespaces(ctx, &wf.ListNamespacesRequest{})
	if err != nil {
		return err
	}
	if len(all.Namespaces) == 1 && all.Namespaces[0].GetNamespaceInfo().GetName() == "temporal-system" {
		_, err = service.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: sample, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		if err != nil {
			return err
		}
		all, err = service.ListNamespaces(ctx, &wf.ListNamespacesRequest{})
		if err != nil {
			return err
		}
	}
	if len(all.Namespaces) != 2 || len(all.NextPageToken) != 0 {
		return fmt.Errorf("unexpected namespace count %d", len(all.Namespaces))
	}
	const path = "/api/v1/namespaces"
	var cursor []byte
	var systemToken string
	var alternateErrors []error
	seen := map[string]bool{}
	for index := 0; index <= len(all.Namespaces); index++ {
		reference, err := service.ListNamespaces(ctx, &wf.ListNamespacesRequest{PageSize: 1, NextPageToken: cursor})
		if err != nil {
			return err
		}
		standard := base64.StdEncoding.EncodeToString(cursor)
		page, err := gatewayPage(ctx, path, "nextPageToken", standard)
		if err != nil {
			return err
		}
		if !bytes.Equal(page.NextPageToken, reference.NextPageToken) || len(page.Namespaces) != len(reference.Namespaces) {
			return fmt.Errorf("HTTP and gRPC disagree at page %d", index)
		}
		if index == len(all.Namespaces) {
			if len(page.Namespaces) != 0 || len(page.NextPageToken) != 0 {
				return errors.New("expected empty terminal namespace page")
			}
			break
		}
		if len(page.Namespaces) != 1 || len(page.NextPageToken) != 16 {
			return fmt.Errorf("missing namespace or cursor at page %d", index)
		}
		info := page.Namespaces[0].NamespaceInfo
		want := all.Namespaces[index].GetNamespaceInfo()
		if info.Name != want.GetName() || info.ID != want.GetId() || info.ID != reference.Namespaces[0].GetNamespaceInfo().GetId() || seen[info.Name] {
			return fmt.Errorf("namespace mismatch at page %d", index)
		}
		seen[info.Name] = true
		if info.Name == "temporal-system" {
			systemToken = base64.StdEncoding.EncodeToString(page.NextPageToken)
		}
		if index == 1 {
			for _, encoded := range []string{base64.URLEncoding.EncodeToString(cursor), standard[:4] + "\r\n" + standard[4:]} {
				again, err := gatewayPage(ctx, "/cluster/namespaces", "next_page_token", encoded)
				if err != nil {
					alternateErrors = append(alternateErrors, err)
					continue
				}
				if len(again.Namespaces) != 1 || again.Namespaces[0].NamespaceInfo != info || !bytes.Equal(again.NextPageToken, page.NextPageToken) {
					return errors.New("alternate encoding changed the continuation")
				}
			}
		}
		cursor = page.NextPageToken
	}
	if !seen[sample] || !seen["temporal-system"] || len(systemToken) != 24 {
		return errors.New("namespace traversal missed expected rows")
	}
	fmt.Printf("gateway %s namespace pages=1,1,0 gRPC=HTTP cursor bytes=16\n", impl)
	for i, raw := range []string{systemToken[:22], systemToken[:23], systemToken + "!", systemToken[:4] + "\r\n!" + systemToken[5:], "AA=A", "+_8=", "A A=", "%"} {
		if _, err := base64.StdEncoding.DecodeString(raw); err == nil {
			return errors.New("invalid standard token control")
		}
		_, err := base64.URLEncoding.DecodeString(raw)
		if err == nil {
			return errors.New("invalid URL token control")
		}
		message := fmt.Sprintf("parsing field %q: %v", "next_page_token", err)
		if err := check(fmt.Sprintf("page-invalid-%d", i), path+"?nextPageToken="+url.QueryEscape(raw), message); err != nil {
			return err
		}
	}
	return errors.Join(alternateErrors...)
}
