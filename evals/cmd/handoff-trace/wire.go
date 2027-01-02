package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

const maxMessage = 1 << 20

// One gRPC call as seen on the wire.
type call struct {
	conn            int
	client, server  uint16
	path, budget    string // grpc-timeout is the time that the caller allows
	start, end      time.Time
	status, message string
	how             string // why it ended without a status
	in, out         []byte
}

// One direction of a connection.
type half struct {
	next    uint32
	pending map[uint32][]byte
	buf     []byte
	dec     *hpack.Decoder
	block   []byte
	stream  uint32
	ends    bool
}

type conn struct {
	id             int
	client, server uint16
	sides          [2]half // from the client, from the server
	greeted, other bool
	calls          map[uint32]*call
}

type capture struct {
	ports map[uint16]bool
	conns map[[2]uint16]*conn
	all   []*conn
	calls []*call
	wants func(path string) bool
	last  time.Time
}

func newHalf(next uint32) half {
	dec := hpack.NewDecoder(4096, nil)
	dec.SetAllowedMaxDynamicTableSize(1 << 20)
	return half{next: next, pending: map[uint32][]byte{}, dec: dec}
}

func (c *capture) read(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	head := make([]byte, 24)
	if _, err := io.ReadFull(r, head); err != nil {
		return err
	}
	order := binary.LittleEndian
	if order.Uint32(head) != 0xa1b2c3d4 || order.Uint32(head[20:]) != 1 {
		return fmt.Errorf("expected a little-endian Ethernet capture, got % x", head)
	}
	record := make([]byte, 16)
	for {
		if _, err := io.ReadFull(r, record); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		data := make([]byte, order.Uint32(record[8:]))
		if _, err := io.ReadFull(r, data); err != nil {
			return nil // cut off when the capture stopped
		}
		if order.Uint32(record[8:]) != order.Uint32(record[12:]) {
			return fmt.Errorf("truncated packet")
		}
		c.last = time.Unix(int64(order.Uint32(record)), int64(order.Uint32(record[4:]))*1000).UTC()
		if err := c.packet(data); err != nil {
			return err
		}
	}
}

func (c *capture) packet(data []byte) error {
	if len(data) < 54 || binary.BigEndian.Uint16(data[12:]) != 0x0800 || data[23] != 6 {
		return nil
	}
	ip := data[14:]
	if size := int(binary.BigEndian.Uint16(ip[2:])); size != 0 && size <= len(ip) {
		ip = ip[:size]
	}
	tcp := ip[int(ip[0]&15)*4:]
	src, dst := binary.BigEndian.Uint16(tcp), binary.BigEndian.Uint16(tcp[2:])
	seq, flags := binary.BigEndian.Uint32(tcp[4:]), tcp[13]
	body := tcp[int(tcp[12]>>4)*4:]
	const fin, syn, rst, ack = 1, 2, 4, 16
	if flags&(syn|ack) == syn {
		if c.ports[dst] {
			n := &conn{id: len(c.all), client: src, server: dst, calls: map[uint32]*call{}}
			n.sides = [2]half{newHalf(seq + 1), newHalf(0)}
			c.all, c.conns[[2]uint16{src, dst}] = append(c.all, n), n
		}
		return nil
	}
	n, side := c.conns[[2]uint16{src, dst}], 0
	if !c.ports[dst] || n == nil {
		n, side = c.conns[[2]uint16{dst, src}], 1
	}
	if n == nil {
		return nil
	}
	if flags&syn != 0 {
		n.sides[1].next = seq + 1
		return nil
	}
	h := &n.sides[side]
	if len(body) > 0 {
		h.pending[seq] = bytes.Clone(body)
		for more := true; more; {
			more = false
			for at, part := range h.pending {
				skip := int32(h.next - at)
				if skip < 0 {
					continue
				}
				delete(h.pending, at)
				if int(skip) < len(part) {
					h.buf = append(h.buf, part[skip:]...)
					h.next += uint32(len(part) - int(skip))
				}
				more = true
			}
		}
		if err := c.frames(n, side); err != nil {
			return fmt.Errorf("connection %d %d->%d: %w", n.id, n.client, n.server, err)
		}
	}
	if flags&(fin|rst) != 0 {
		for id := range n.calls {
			c.finish(n, id, []string{"client closed", "server closed"}[side])
		}
	}
	return nil
}

func (c *capture) finish(n *conn, id uint32, how string) {
	if k := n.calls[id]; k != nil {
		k.end, k.how = c.last, how
		delete(n.calls, id)
	}
}

func (c *capture) frames(n *conn, side int) error {
	h := &n.sides[side]
	if n.other {
		h.buf = nil
		return nil
	}
	if side == 0 && !n.greeted {
		size := min(len(h.buf), len(http2.ClientPreface))
		if string(h.buf[:size]) != http2.ClientPreface[:size] {
			n.other = true
			return nil
		}
		if size < len(http2.ClientPreface) {
			return nil
		}
		n.greeted, h.buf = true, h.buf[size:]
	}
	for len(h.buf) >= 9 {
		size := int(h.buf[0])<<16 | int(h.buf[1])<<8 | int(h.buf[2])
		if len(h.buf) < 9+size {
			return nil
		}
		kind, flags, id := http2.FrameType(h.buf[3]), http2.Flags(h.buf[4]), binary.BigEndian.Uint32(h.buf[5:])&(1<<31-1)
		body := h.buf[9 : 9+size]
		h.buf = h.buf[9+size:]
		if (kind == http2.FrameData || kind == http2.FrameHeaders) && flags.Has(http2.FlagDataPadded) {
			body = body[1 : len(body)-int(body[0])]
		}
		switch kind {
		case http2.FrameHeaders:
			if flags.Has(http2.FlagHeadersPriority) {
				body = body[5:]
			}
			h.block, h.stream, h.ends = bytes.Clone(body), id, flags.Has(http2.FlagHeadersEndStream)
		case http2.FrameContinuation:
			h.block = append(h.block, body...)
		case http2.FrameData:
			if k := n.calls[id]; k != nil {
				if to := []*[]byte{&k.in, &k.out}[side]; c.wants(k.path) && len(*to)+len(body) <= maxMessage {
					*to = append(*to, body...)
				}
			}
			if side == 1 && flags.Has(http2.FlagDataEndStream) {
				c.finish(n, id, "no status")
			}
			continue
		case http2.FrameRSTStream:
			c.finish(n, id, fmt.Sprintf("%s reset %s", []string{"client", "server"}[side], http2.ErrCode(binary.BigEndian.Uint32(body))))
			continue
		default:
			continue
		}
		if !flags.Has(http2.FlagHeadersEndHeaders) {
			continue
		}
		fields, err := h.dec.DecodeFull(h.block)
		if err != nil {
			return err
		}
		k := n.calls[h.stream]
		if k == nil && side == 0 {
			k = &call{conn: n.id, client: n.client, server: n.server, start: c.last}
			n.calls[h.stream] = k
			c.calls = append(c.calls, k)
		}
		if k == nil {
			continue // reset before the answer
		}
		for _, f := range fields {
			switch f.Name {
			case ":path":
				k.path = f.Value
			case "grpc-timeout":
				k.budget = f.Value
			case "grpc-status":
				k.status = f.Value
			case "grpc-message":
				k.message = f.Value
			}
		}
		if side == 1 && h.ends {
			c.finish(n, h.stream, "")
		}
	}
	return nil
}

// The first message of one direction.
func message(data []byte) ([]byte, error) {
	if len(data) < 5 || len(data) < 5+int(binary.BigEndian.Uint32(data[1:])) {
		return nil, io.ErrUnexpectedEOF
	}
	body := data[5 : 5+binary.BigEndian.Uint32(data[1:])]
	if data[0] == 0 {
		return body, nil
	}
	z, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(z)
}
