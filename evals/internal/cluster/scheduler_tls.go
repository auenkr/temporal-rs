package cluster

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

var schedulerTLSDir string
var schedulerGeneration string

func PrepareSchedulerTLS() (func(), error) {
	if os.Getenv("SCHEDULER_OWNER_TLS") != "1" {
		return func() {}, nil
	}
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" ||
		os.Getenv("EVALS_SCENARIO") != "scheduler_transfer_retry" || os.Getenv("SCHEDULER_CLAIM_COMMITTED") != "1" ||
		(db != "temporal_baseline" && db != "temporal_rust_history") || !filepath.IsAbs(os.Getenv("RUNNER_TEMP")) {
		return nil, fmt.Errorf("scheduler TLS requires isolated Actions databases")
	}
	dir, err := os.MkdirTemp(os.Getenv("RUNNER_TEMP"), "scheduler-internode-")
	if err != nil {
		return nil, err
	}
	if err := issueSchedulerCertificates(dir); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	schedulerTLSDir = dir
	return func() {
		schedulerTLSDir = ""
		schedulerGeneration = ""
		os.RemoveAll(dir)
	}, nil
}

func issueSchedulerCertificates(dir string) error {
	template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
	if err != nil {
		return err
	}
	before, after, ok := strings.Cut(string(template), "        frontend:\n")
	if !ok || !strings.Contains(before, "        internode:\n") {
		return fmt.Errorf("missing internode TLS profile")
	}
	config := strings.Replace(before, "TEMPORAL_TLS_REQUIRE_CLIENT_AUTH", "EVAL_INTERNODE_REQUIRE_AUTH", 1)
	config = strings.ReplaceAll(config, "TEMPORAL_TLS_SERVER_CA_CERT", "EVAL_INTERNODE_CA") + "        frontend:\n" + after
	if err := os.WriteFile(filepath.Join(dir, "server.yaml"), []byte(config), 0600); err != nil {
		return err
	}
	now := time.Now()
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "scheduler fixture"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(2 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	ca, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	write := func(name, kind string, data []byte) error {
		return os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600)
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &ca.PublicKey, ca)
	if err != nil {
		return err
	}
	if err := write("ca.pem", "CERTIFICATE", der); err != nil {
		return err
	}
	for index, role := range []string{"frontend", "history", "matching", "worker", "observer", "probe", "history-next", "observer-next"} {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return err
		}
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(index + 2)), Subject: pkix.Name{CommonName: role},
			NotBefore: root.NotBefore, NotAfter: root.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		if !strings.HasPrefix(role, "observer") && role != "probe" {
			leaf.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
			leaf.ExtKeyUsage = append(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, root, &key.PublicKey, ca)
		if err != nil {
			return err
		}
		if err := write(role+".pem", "CERTIFICATE", der); err != nil {
			return err
		}
		data, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return err
		}
		if err := write(role+".key", "PRIVATE KEY", data); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) RotateSchedulerIdentity() error {
	if schedulerTLSDir == "" || schedulerGeneration != "" || c.processes["history"] != nil || os.Getenv("SCHEDULER_GO_TARGET") != "1" {
		return fmt.Errorf("scheduler identity rotation requires stopped History and isolated mTLS")
	}
	schedulerGeneration = "-next"
	return nil
}

func schedulerInternodeEnv(service string) ([]string, error) {
	dir := schedulerTLSDir
	identity := service
	if service == "history" {
		identity += schedulerGeneration
	}
	env := []string{"TEMPORAL_SERVER_CONFIG_FILE_PATH=" + dir + "/server.yaml",
		"EVAL_INTERNODE_REQUIRE_AUTH=true", "EVAL_INTERNODE_CA=" + dir + "/ca.pem",
		"TEMPORAL_TLS_INTERNODE_SERVER_NAME=127.0.0.1", "TEMPORAL_TLS_SERVER_CERT=" + dir + "/" + identity + ".pem",
		"TEMPORAL_TLS_SERVER_KEY=" + dir + "/" + identity + ".key"}
	if service == "history" {
		env = append(env, "EVALS_OWNER_MTLS=1")
		if os.Getenv("SCHEDULER_GO_TARGET") == "1" {
			env = append(env, "EVALS_ADOPT_GO_TARGET=1")
		}
		for _, role := range []string{"history", "observer"} {
			cert, err := os.ReadFile(filepath.Join(dir, role+schedulerGeneration+".pem"))
			if err != nil {
				return nil, err
			}
			block, _ := pem.Decode(cert)
			if block == nil {
				return nil, fmt.Errorf("missing %s certificate", role)
			}
			env = append(env, fmt.Sprintf("EVALS_OWNER_%s=%x", strings.ToUpper(role), sha256.Sum256(block.Bytes)))
		}
	}
	return env, nil
}

func schedulerTLS(role string) (*tls.Config, error) {
	dir := schedulerTLSDir
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid scheduler CA")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, role+".pem"), filepath.Join(dir, role+".key"))
	if err != nil {
		return nil, err
	}
	return &tls.Config{ServerName: "127.0.0.1", RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}

func SchedulerHistory(observer bool) (*grpc.ClientConn, error) {
	if observer {
		return schedulerPeer("observer" + schedulerGeneration)
	}
	return schedulerPeer("probe")
}

func PriorSchedulerObserver() (*grpc.ClientConn, error) {
	if schedulerGeneration != "-next" {
		return nil, fmt.Errorf("scheduler observer has not rotated")
	}
	return schedulerPeer("observer")
}

func schedulerPeer(role string) (*grpc.ClientConn, error) {
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if schedulerTLSDir != "" {
		cfg, err := schedulerTLS(role)
		if err != nil {
			return nil, err
		}
		cert, err := os.ReadFile(filepath.Join(schedulerTLSDir, "history"+schedulerGeneration+".pem"))
		if err != nil {
			return nil, err
		}
		block, _ := pem.Decode(cert)
		cfg.VerifyConnection = func(state tls.ConnectionState) error {
			if block == nil || len(state.PeerCertificates) == 0 || !bytes.Equal(state.PeerCertificates[0].Raw, block.Bytes) {
				return fmt.Errorf("unexpected scheduler History identity")
			}
			return nil
		}
		creds = credentials.NewTLS(cfg)
	}
	return grpc.NewClient(health["history"].address, grpc.WithTransportCredentials(creds))
}
