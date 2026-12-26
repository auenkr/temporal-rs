package cassandra_test

import (
    "encoding/base64"
    "os"
    "os/exec"
    "path/filepath"
    "testing"
    "time"

    "github.com/gocql/gocql"
    "github.com/stretchr/testify/require"
    "go.temporal.io/server/common/auth"
    "go.temporal.io/server/common/config"
    connector "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
    "go.temporal.io/server/common/resolver"
)

func TestMatchingConfig(t *testing.T) {
    path := func(name string) string { return filepath.Join(os.Getenv("TLS_DIR"), name) }
    data := func(name string) string {
        raw, err := os.ReadFile(path(name))
        require.NoError(t, err)
        return base64.StdEncoding.EncodeToString(raw)
    }
    for _, mode := range []string{"files", "data", "wrong-name", "wrong-ca", "missing-client", "write-timeout", "two", "wrong-dc"} {
        t.Run(mode, func(t *testing.T) {
            settings := &config.CassandraConsistencySettings{Consistency:"local_one", SerialConsistency:"serial"}
            cfg := config.Cassandra{Hosts:"127.0.0.1", Port:9142, Keyspace:"matching_test", MaxConns:2,
                ConnectTimeout:3*time.Second, Timeout:4*time.Second, DisableInitialHostLookup:true,
                Consistency:&config.CassandraStoreConsistency{Default:settings},
                TLS:&auth.TLS{Enabled:true, EnableHostVerification:true, ServerName:"cassandra.test", CaFile:path("ca.pem"), CertFile:path("client.pem"), KeyFile:path("client.key")}}
            switch mode {
            case "data":
                cfg.TLS = &auth.TLS{Enabled:true, EnableHostVerification:true, ServerName:"127.0.0.1", CaData:data("ca.pem"), CertData:data("client.pem"), KeyData:data("client.key")}
            case "wrong-name": cfg.TLS.ServerName = "wrong.test"
            case "wrong-ca": cfg.TLS.CaFile = path("unrelated.pem")
            case "missing-client": cfg.TLS.CertFile, cfg.TLS.KeyFile = "", ""
            case "write-timeout": cfg.WriteTimeout = 2*time.Second
            case "two": settings.Consistency = "TWO"
            case "wrong-dc": cfg.DisableInitialHostLookup=false; cfg.Datacenter="absent"
            }
            cluster, err := connector.NewCassandraCluster(cfg, resolver.NewNoopResolver())
            require.NoError(t, err)
            require.Equal(t, 2, cluster.NumConns)
            require.Equal(t, gocql.Serial, cluster.SerialConsistency)
            if mode != "two" { require.Equal(t, gocql.LocalOne, cluster.Consistency) }
            if mode == "write-timeout" { require.Equal(t, 2*time.Second, cluster.WriteTimeout) } else { require.Equal(t, cluster.Timeout, cluster.WriteTimeout) }
            session, err := cluster.CreateSession()
            if err == nil {
                defer session.Close()
                var version string
                err = session.Query("SELECT curr_version FROM schema_version WHERE keyspace_name=?", cfg.Keyspace).Scan(&version)
                if err == nil { require.Equal(t, "1.13", version) }
            }
            if mode == "files" || mode == "data" || mode == "write-timeout" { require.NoError(t,err) } else { require.Error(t,err) }
            output, err := exec.Command(os.Getenv("RUST_CONFIG"), mode).CombinedOutput()
            require.NoError(t,err,"%s",output)
            t.Logf("%s", output)
        })
    }
}
