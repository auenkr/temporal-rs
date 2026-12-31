package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// Only the first Worker's disposable, non-TLS PostgreSQL connections use
// this relay. A fixture trigger marks precisely the fourth queue INSERT.
// Never forward the selected completion. The child is killed while waiting.
func seedFault(t *testing.T, parent context.Context, lostAck bool) (string, <-chan string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	stop := func() {
		cancel()
		listener.Close()
	}
	t.Cleanup(stop)
	hit := make(chan string, 1)
	go func() {
		for {
			worker, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer worker.Close()
				db, err := (&net.Dialer{}).DialContext(ctx, "tcp4", "127.0.0.1:5432")
				if err != nil {
					return
				}
				defer db.Close()
				closeOnCancel := context.AfterFunc(ctx, func() { db.Close(); worker.Close() })
				defer closeOnCancel()
				go func() {
					_, _ = io.Copy(db, worker)
					db.Close()
				}()
				var header [5]byte
				marked := false
				for {
					if _, err := io.ReadFull(db, header[:]); err != nil {
						return
					}
					size := binary.BigEndian.Uint32(header[1:])
					if size < 4 || size > 64<<20 {
						return
					}
					body := make([]byte, size-4)
					if _, err := io.ReadFull(db, body); err != nil {
						return
					}
					if header[0] == 'N' && bytes.Contains(body, []byte("evals-seed-fourth-insert")) {
						marked = true
					}
					if marked && header[0] == 'C' {
						tag := string(bytes.TrimSuffix(body, []byte{0}))
						if (!lostAck && tag == "INSERT 0 1") || (lostAck && tag == "COMMIT") {
							select {
							case hit <- tag:
							case <-ctx.Done():
							}
							<-ctx.Done()
							return
						}
					}
					if _, err := worker.Write(header[:]); err != nil {
						return
					}
					if _, err := worker.Write(body); err != nil {
						return
					}
				}
			}()
		}
	}()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	return port, hit, stop
}
