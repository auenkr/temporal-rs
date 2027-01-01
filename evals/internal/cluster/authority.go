package cluster

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"net"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// Send an empty HealthCheckRequest. Standard gRPC clients normalize the
// authority, so use a framer to distinguish absent and explicitly empty values.
func authorityProbe(address string, authorities []string, contentType string, host bool) (bool, error) {
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return false, err
	}
	scheme := "http"
	if schedulerTLSDir != "" && address != FrontendAddress {
		cfg, err := schedulerTLS("probe")
		if err != nil {
			return false, err
		}
		cfg.NextProtos = []string{"h2"}
		conn = tls.Client(conn, cfg)
		scheme = "https"
	}
	if address == FrontendAddress && ContinuousNexusTLS() {
		cfg, err := NexusClientTLS()
		if err != nil {
			return false, err
		}
		cfg.NextProtos = []string{"h2"}
		conn = tls.Client(conn, cfg)
		scheme = "https"
	}
	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		return false, err
	}
	f := http2.NewFramer(conn, conn)
	f.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	if err := f.WriteSettings(); err != nil {
		return false, err
	}
	var block bytes.Buffer
	enc := hpack.NewEncoder(&block)
	fields := []hpack.HeaderField{
		{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: scheme},
		{Name: ":path", Value: "/grpc.health.v1.Health/Check"},
	}
	for _, authority := range authorities {
		fields = append(fields, hpack.HeaderField{Name: ":authority", Value: authority})
	}
	if host {
		fields = append(fields, hpack.HeaderField{Name: "host", Value: "localhost"})
	}
	fields = append(fields, hpack.HeaderField{Name: "content-type", Value: contentType}, hpack.HeaderField{Name: "te", Value: "trailers"})
	for _, field := range fields {
		if err := enc.WriteField(field); err != nil {
			return false, err
		}
	}
	if err := f.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block.Bytes(), EndHeaders: true}); err != nil {
		return false, err
	}
	if err := f.WriteData(1, true, make([]byte, 5)); err != nil {
		return false, err
	}
	for {
		frame, err := f.ReadFrame()
		if err != nil {
			return false, err
		}
		switch v := frame.(type) {
		case *http2.SettingsFrame:
			if !v.IsAck() {
				if err := f.WriteSettingsAck(); err != nil {
					return false, err
				}
			}
		case *http2.RSTStreamFrame:
			if v.StreamID != 1 || v.ErrCode != http2.ErrCodeProtocol {
				return false, fmt.Errorf("unexpected reset %v", v)
			}
			return false, nil
		case *http2.MetaHeadersFrame:
			for _, field := range v.Fields {
				if field.Name == "grpc-status" {
					if field.Value != "0" {
						return false, fmt.Errorf("health returned grpc-status %s", field.Value)
					}
					return true, nil
				}
			}
		}
	}
}

// CheckAuthorities compares HTTP/2 authority handling on the gRPC health endpoint.
func CheckAuthorities(address, impl string) error {
	for _, test := range []struct {
		name        string
		values      []string
		contentType string
		host, want  bool
	}{
		{"ordinary", []string{"localhost:7233"}, "application/grpc", false, true},
		{"dns", []string{"frontend.example.org"}, "application/grpc", false, true},
		{"mixed case", []string{"FRONTEND.Example.org:443"}, "application/grpc", false, true},
		{"absolute dns", []string{"frontend.example.org.:7233"}, "application/grpc", false, true},
		{"ipv4", []string{"127.0.0.1:7233"}, "application/grpc", false, true},
		{"ipv6", []string{"[::1]"}, "application/grpc", false, true},
		{"ipv6 port", []string{"[2001:db8::1]:7233"}, "application/grpc", false, true},
		{"membership", []string{""}, "application/grpc", false, true},
		{"malformed", []string{"bad authority"}, "application/grpc", false, false},
		{"duplicate", []string{"", "localhost"}, "application/grpc", false, false},
		{"ambiguous host", []string{""}, "application/grpc", true, false},
		{"non-gRPC", []string{""}, "application/json", false, false},
	} {
		if impl == Go && !test.want {
			continue
		}
		ok, err := authorityProbe(address, test.values, test.contentType, test.host)
		if err != nil || ok != test.want {
			return fmt.Errorf("%s authority %s: success=%t, expected %t, error=%v", impl, test.name, ok, test.want, err)
		}
		fmt.Printf("%s authority %s accepted=%t\n", impl, test.name, ok)
	}
	return nil
}
