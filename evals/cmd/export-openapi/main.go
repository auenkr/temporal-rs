// Command export-openapi copies the pinned API module's compressed public
// specifications for offline embedding in the Rust Frontend.
package main

import (
	"bytes"
	"compress/gzip"
	"io"
	"log"
	"os"
	"path/filepath"

	"go.temporal.io/api/temporalproto/openapi"
)

func main() {
	dir := "../rust/crates/temporal-server/openapi"
	if err := os.MkdirAll(dir, 0755); err != nil {
		log.Fatal(err)
	}
	for name, data := range map[string][]byte{"swagger.json.gz": openapi.OpenAPIV2JSONSpec, "openapi.yaml.gz": openapi.OpenAPIV3YAMLSpec} {
		r, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			log.Fatal(err)
		}
		if n, err := io.Copy(io.Discard, r); err != nil || n == 0 {
			log.Fatalf("invalid %s (%d bytes): %v", name, n, err)
		}
		if err := r.Close(); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0644); err != nil {
			log.Fatal(err)
		}
	}
}
