package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	cqlPrepare = 0x09
	cqlExecute = 0x0a
	cqlBatch   = 0x0d
	cqlResult  = 0x08
	cqlError   = 0x00

	cqlUnprepared = 0x2500
)

// cqlProxy forwards plain CQL v4 frames to the Cassandra of the fixture. Armed,
// it withholds the response to the first matching request. Cassandra answered,
// so the write is decided, and only the client does not know. UNPREPARED is no
// answer in this sense: it passes, and the next response is withheld.
type cqlProxy struct {
	port     int
	mu       sync.Mutex
	prepared map[string]string
	match    func(op byte, statements string, body []byte) bool
	requests int
	withheld []byte
	// Everything below counts or changes all connections.
	conns      []net.Conn
	delay      time.Duration
	prepares   int
	unprepared int
	// The next statement with this text gets a wrong ID, as if it came from a
	// server of another version.
	wrongID string
}

func startCQLProxy(t *testing.T, target string) *cqlProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	p := &cqlProxy{port: listener.Addr().(*net.TCPAddr).Port, prepared: map[string]string{}}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, server)
			p.mu.Unlock()
			p.serve(client, server)
		}
	}()
	return p
}

// arm counts the matching requests and loses the response to the first one.
func (p *cqlProxy) arm(match func(op byte, statements string, body []byte) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.match, p.requests, p.withheld = match, 0, nil
}

// counts returns how many PREPARE requests and UNPREPARED errors passed.
func (p *cqlProxy) counts() (prepares, unprepared int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.prepares, p.unprepared
}

func (p *cqlProxy) mistake(statement string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wrongID = statement
}

// cut closes every connection. New ones are accepted right away.
func (p *cqlProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
}

// seen returns the number of matching requests and the withheld response.
func (p *cqlProxy) seen() (int, []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests, p.withheld
}

func readCQLFrame(r io.Reader) (header, body []byte, err error) {
	header = make([]byte, 9)
	if _, err = io.ReadFull(r, header); err != nil {
		return nil, nil, err
	}
	body = make([]byte, binary.BigEndian.Uint32(header[5:]))
	_, err = io.ReadFull(r, body)
	return header, body, err
}

// withoutCQLWarnings skips the list of strings before a response with the flag
// for warnings. Cassandra warns about the first statement that is prepared
// after USE. It returns nil for other flags, which the fixture does not use.
func withoutCQLWarnings(header, body []byte) []byte {
	if header[1] == 0 {
		return body
	}
	if header[1] != 0x08 || len(body) < 2 {
		return nil
	}
	count, body := binary.BigEndian.Uint16(body), body[2:]
	for ; count > 0; count-- {
		if len(body) < 2 {
			return nil
		}
		size := 2 + int(binary.BigEndian.Uint16(body))
		if len(body) < size {
			return nil
		}
		body = body[size:]
	}
	return body
}

func (p *cqlProxy) serve(client, server net.Conn) {
	// Streams of this connection with a statement that is being prepared, and
	// those with a response to withhold.
	preparing, lose := map[string]string{}, map[string]bool{}
	pump := func(from, to net.Conn, drop func(header, body []byte) bool) {
		defer from.Close()
		defer to.Close()
		for {
			header, body, err := readCQLFrame(from)
			if err != nil {
				return
			}
			if drop(header, body) {
				continue
			}
			time.Sleep(p.delay)
			if _, err := to.Write(append(header, body...)); err != nil {
				return
			}
		}
	}
	go pump(client, server, func(header, body []byte) bool {
		stream, op := string(header[2:4]), header[4]
		p.mu.Lock()
		defer p.mu.Unlock()
		if op == cqlPrepare && len(body) >= 4 {
			// The driver also prepares its own queries of the system tables.
			if !strings.Contains(string(body[4:]), "system") {
				p.prepares++
			}
			preparing[stream] = string(body[4:])
		}
		if p.match == nil || op != cqlExecute && op != cqlBatch {
			return false
		}
		var statements []string
		for id, statement := range p.prepared {
			if bytes.Contains(body, []byte(id)) {
				statements = append(statements, statement)
			}
		}
		if p.match(op, strings.Join(statements, "\n"), body) {
			p.requests++
			lose[stream] = p.withheld == nil
		}
		return false
	})
	go pump(server, client, func(header, body []byte) bool {
		stream := string(header[2:4])
		p.mu.Lock()
		defer p.mu.Unlock()
		if statement, ok := preparing[stream]; ok {
			delete(preparing, stream)
			// A RESULT of the kind "prepared" starts with the statement ID.
			result := withoutCQLWarnings(header, body)
			if header[4] == cqlResult && len(result) > 6 && result[3] == 4 {
				size := int(binary.BigEndian.Uint16(result[4:]))
				if len(result) >= 6+size {
					p.prepared[string(result[6:6+size])] = statement
					if p.wrongID != "" && strings.Contains(statement, p.wrongID) {
						p.wrongID = ""
						result[6] ^= 0xff
					}
				}
			}
		}
		forgotten := header[4] == cqlError && len(body) >= 4 && binary.BigEndian.Uint32(body) == cqlUnprepared
		if forgotten {
			p.unprepared++
		}
		if lose[stream] {
			delete(lose, stream)
			if forgotten || p.withheld != nil {
				return false
			}
			p.withheld = append([]byte{header[4]}, body...)
			return true
		}
		return false
	})
}
