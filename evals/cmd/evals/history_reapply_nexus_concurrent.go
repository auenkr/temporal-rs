package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// Stage the complete headers and all but one body byte on separate loopback
// connections. No request can complete until the common release. Join every
// response before reading history or replacing the sole History owner.
func nexusConcurrent(ctx context.Context, source, duplicate string, due time.Time, request func(string, string) (*http.Request, error)) (string, error) {
	ctx, cancel := context.WithDeadline(ctx, due)
	defer cancel()
	deadline, _ := ctx.Deadline()
	type attempt struct {
		state  string
		req    *http.Request
		conn   net.Conn
		last   byte
		status int
		err    error
	}
	calls := []attempt{{state: "succeeded"}, {state: "failed"}, {state: "canceled"}, {state: duplicate}}
	for i := range calls {
		call := &calls[i]
		req, err := request(source, call.state)
		if err != nil {
			return "", err
		}
		if req.URL.Hostname() != "127.0.0.1" || req.ContentLength <= 0 {
			return "", fmt.Errorf("expected a loopback callback with a body")
		}
		req.Close = true
		var wire bytes.Buffer
		if err := req.Write(&wire); err != nil {
			return "", err
		}
		conn, err := new(net.Dialer).DialContext(ctx, "tcp4", req.URL.Host)
		if err != nil {
			return "", err
		}
		defer conn.Close()
		if err := conn.SetDeadline(deadline); err != nil {
			return "", err
		}
		prefix := wire.Next(wire.Len() - 1)
		if _, err := conn.Write(prefix); err != nil {
			return "", err
		}
		call.conn, call.req, call.last = conn, req, wire.Bytes()[0]
	}
	release := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(len(calls))
	done.Add(len(calls))
	for i := range calls {
		go func(call *attempt) {
			defer done.Done()
			ready.Done()
			<-release
			if _, err := call.conn.Write([]byte{call.last}); err != nil {
				call.err = err
				return
			}
			resp, err := http.ReadResponse(bufio.NewReader(call.conn), call.req)
			if err != nil {
				call.err = err
				return
			}
			call.status = resp.StatusCode
			resp.Body.Close()
		}(&calls[i])
	}
	ready.Wait()
	close(release)
	done.Wait()
	winner := ""
	for _, call := range calls {
		fmt.Printf("Nexus contender state=%s HTTP=%d err=%v\n", call.state, call.status, call.err)
	}
	for _, call := range calls {
		if call.err != nil {
			return "", call.err
		}
		switch call.status {
		case http.StatusOK:
			if winner != "" {
				return "", fmt.Errorf("multiple accepted callbacks: %s and %s", winner, call.state)
			}
			winner = call.state
		case http.StatusNotFound:
		default:
			return "", fmt.Errorf("unexpected concurrent %s HTTP %d", call.state, call.status)
		}
	}
	if winner == "" {
		return "", fmt.Errorf("no accepted callback")
	}
	return winner, nil
}
