package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func checkSearch(dir string) error {
	var proof struct {
		Namespace string
		Runs      map[string]string
	}
	if err := read(dir, "search.json", &proof); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	l := &ledger{Namespace: proof.Namespace, Runs: map[string]run{}}
	labels := []string{"red", "blue"}
	if os.Getenv("CANARY_SEARCH_PAGES") == "true" {
		labels = append(labels, "green")
	}
	for _, id := range labels {
		rid := proof.Runs[id]
		var h history.History
		if err := read(dir, rid+".json", &h); err != nil {
			return err
		}
		l.Runs[rid] = run{id, "SearchProbe", enum.WORKFLOW_EXECUTION_STATUS_COMPLETED, h.Events}
	}
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	keys := map[string]string{}
	if err := inspect(ctx, os.Getenv("DBNAME"), func(tx pgx.Tx) error {
		var raw []byte
		if err := tx.QueryRow(ctx, "SELECT data FROM namespaces WHERE name=$1", proof.Namespace).Scan(&raw); err != nil {
			return err
		}
		var ns persistence.NamespaceDetail
		if err := proto.Unmarshal(raw, &ns); err != nil {
			return err
		}
		for key, alias := range ns.GetConfig().GetCustomSearchAttributeAliases() {
			keys[alias] = key
		}
		if os.Getenv("CANARY_SEARCH_SWAP") == "true" {
			for _, stage := range []string{"before", "after"} {
				var aliases map[string]string
				if err := read(dir, stage+"-aliases.json", &aliases); err != nil {
					return err
				}
				if len(aliases) != 2 || !maps.Equal(aliases, ns.GetConfig().GetCustomSearchAttributeAliases()) {
					return fmt.Errorf("%s aliases %v differ from persisted %v", stage, aliases, keys)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Println("namespace mappings", keys)
	if keys["ProbeLabel"] == "" || keys["ProbeScore"] == "" {
		return fmt.Errorf("missing persisted mappings")
	}
	// Frontend returns aliases. Compare the full events after restoring physical names.
	for rid, r := range l.Runs {
		for _, e := range r.Events {
			a := e.GetUpsertWorkflowSearchAttributesEventAttributes().GetSearchAttributes().GetIndexedFields()
			for alias, key := range keys {
				if a[alias] != nil {
					if a[key] != nil {
						return fmt.Errorf("alias collision %s", rid)
					}
					a[key] = a[alias]
					delete(a, alias)
				}
			}
		}
	}
	if err := validateClosed(l, s, len(labels), func(run) string { return "sdk-canary" }, false); err != nil {
		return err
	}
	return inspect(ctx, os.Getenv("VISIBILITY_DBNAME"), func(tx pgx.Tx) error {
		for i, id := range labels {
			var label string
			var score int
			err := tx.QueryRow(ctx, "SELECT search_attributes->>($3::text), (search_attributes->>($4::text))::int FROM executions_visibility WHERE namespace_id=$1 AND run_id=$2",
				s.Namespace, proof.Runs[id], keys["ProbeLabel"], keys["ProbeScore"]).Scan(&label, &score)
			if err != nil || label != "done-"+id || score != 11+i {
				return fmt.Errorf("visibility %s %q %d: %v", id, label, score, err)
			}
			fmt.Println("verified history, pointer, visibility", proof.Runs[id], label, score)
		}
		return nil
	})
}
