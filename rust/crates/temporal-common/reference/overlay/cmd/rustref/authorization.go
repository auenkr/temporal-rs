package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"google.golang.org/grpc"
)

func (c *cases) authorization() {
	apis := []string{"", "/", "/grpc.health.v1.Health/Check", "/grpc.health.v1.Health/Watch",
		"/temporal.api.nexusservice.v1.NexusService/DispatchNexusTask",
		"/temporal.api.nexusservice.v1.NexusService/DispatchByNamespaceAndTaskQueue",
		"/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint",
		"/temporal.api.nexusservice.v1.NexusService/CompleteNexusOperation",
		"/temporal.api.workflowservice.v1.WorkflowService/None", "StartWorkflowExecution"}
	for _, service := range []grpc.ServiceDesc{
		workflowservice.WorkflowService_ServiceDesc, operatorservice.OperatorService_ServiceDesc,
		adminservice.AdminService_ServiceDesc, historyservice.HistoryService_ServiceDesc,
	} {
		for _, method := range service.Methods {
			apis = append(apis, "/"+service.ServiceName+"/"+method.MethodName)
		}
		for _, stream := range service.Streams {
			apis = append(apis, "/"+service.ServiceName+"/"+stream.StreamName)
		}
	}
	authorizer := authorization.NewDefaultAuthorizer()
	role := func() authorization.Role { return pick(c, 0, authorization.Role(c.IntN(16))) }
	for _, api := range apis {
		for range 20 {
			system, a, b := role(), role(), role()
			namespace := pick(c, "", "a", "b", "c")
			claims := &authorization.Claims{Subject: "me", AuthType: "jwt", System: system,
				Namespaces: map[string]authorization.Role{"a": a, "b": b}}
			known := !c.chance(8)
			if !known {
				claims = nil
			}
			result, err := authorizer.Authorize(context.Background(), claims,
				&authorization.CallTarget{APIName: api, Namespace: namespace})
			check(err)
			out := []any{result.Decision == authorization.DecisionAllow, nil}
			if result.Principal != nil {
				out[1] = []string{result.Principal.Type, result.Principal.Name}
			}
			c.emit("authorize", []any{api, namespace, known, system, a, b}, out)
		}
	}

	rsaKey := func(bits int) *rsa.PrivateKey {
		key, err := rsa.GenerateKey(crand.Reader, bits)
		check(err)
		return key
	}
	ecKey := func(curve elliptic.Curve) *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(curve, crand.Reader)
		check(err)
		return key
	}
	edPublic, edPrivate, err := ed25519.GenerateKey(crand.Reader)
	check(err)
	rsa1, rsa2, ec1, ec2, ec384 := rsaKey(2048), rsaKey(3072), ecKey(elliptic.P256()), ecKey(elliptic.P256()), ecKey(elliptic.P384())
	set, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
		{Key: &rsa1.PublicKey, KeyID: "rsa1", Algorithm: "RS256", Use: "sig"},
		{Key: &rsa2.PublicKey, KeyID: "rsa2"},
		{Key: &ec1.PublicKey, KeyID: "ec1", Algorithm: "ES256"},
		{Key: &ec2.PublicKey, KeyID: "ec2"},
		{Key: &ec384.PublicKey, KeyID: "ec384", Algorithm: "ES384"},
		{Key: edPublic, KeyID: "ed", Algorithm: "EdDSA"},
	}})
	check(err)
	directory, err := os.MkdirTemp("", "rustref")
	check(err)
	defer func() { check(os.RemoveAll(directory)) }()
	file := filepath.Join(directory, "keys.json")
	check(os.WriteFile(file, set, 0o600))

	type signer struct {
		id     string
		method jwt.SigningMethod
		key    any
	}
	good := []signer{{"rsa1", jwt.SigningMethodRS256, rsa1}, {"rsa2", jwt.SigningMethodRS256, rsa2},
		{"ec1", jwt.SigningMethodES256, ec1}, {"ec2", jwt.SigningMethodES256, ec2}}
	bad := []signer{{"rsa1", jwt.SigningMethodRS256, rsa2}, {"ec1", jwt.SigningMethodES256, ec2},
		{"none", jwt.SigningMethodRS256, rsa1}, {"ec1", jwt.SigningMethodRS256, rsa1},
		{"rsa1", jwt.SigningMethodES256, ec1}, {"rsa1", jwt.SigningMethodPS256, rsa1},
		{"rsa1", jwt.SigningMethodRS512, rsa1}, {"ec384", jwt.SigningMethodES384, ec384},
		{"ed", jwt.SigningMethodEdDSA, edPrivate}, {"rsa1", jwt.SigningMethodHS256, set},
		{"rsa1", jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType}}
	patterns := []string{"", "", "", `^(?P<namespace>\w+)\W(?P<role>\w+)$`, `(?P<role>\w+)@(?P<namespace>\S+)`,
		`(?P<namespace>[[\w.-]+)\s*=\s*(?P<role>read|write)`, `(?i)^x-(?<role>READ|admin)-(?<namespace>.*)$`,
		`(?P<role>\w+)`, `(`, `^(?P<namespace>[^\d:]+)(?P<role>:.*)?$`, `\Q[\E(?P<namespace>\D+)\](?P<role>\pL+)`}
	for range 6000 {
		signer := pick(c, good...)
		if c.chance(6) {
			signer = pick(c, bad...)
		}
		// Hours away from now, because the tests run later.
		date := func() any {
			hours := pick(c, -1, 1) * (2 + c.IntN(100)) * 3600
			return pick[any](c, 0, time.Now().Unix()+int64(hours), float64(time.Now().Unix()+int64(hours))+0.5, "1", nil, 1e300, -1)
		}
		claims := jwt.MapClaims{"sub": pick[any](c, "me", "me", "me", "", c.text())}
		if c.chance(12) {
			claims["sub"] = pick[any](c, nil, 7)
		}
		if c.chance(12) {
			delete(claims, "sub")
		}
		for name, sign := range map[string]int64{"exp": 1, "iat": -1, "nbf": -1} {
			if c.chance(2) {
				claims[name] = time.Now().Unix() + sign*(2+c.Int64N(100))*3600
			} else if c.chance(6) {
				claims[name] = date()
			}
		}
		if c.chance(2) {
			claims["aud"] = pick[any](c, "x", "y", "", []string{"y", "x"}, []string{}, []any{"x", 1}, 3, nil)
		}
		audience := pick(c, "", "", "x", " ")
		name := pick(c, "permissions", "permissions", "perms")
		configured := pick(c, "", "", "perms")
		var permissions []any
		for range c.IntN(6) {
			namespace := pick(c, "temporal-system", "a", "b", "ä", "Temporal-System", "", c.id())
			role := pick(c, "read", "write", "admin", "worker", "Admin", "WRITE", "wor\u212aer", "none", "")
			permissions = append(permissions, pick[any](c, namespace+":"+role, namespace+":"+role, namespace+":"+role,
				role+"@"+namespace, namespace+" = "+role, "x-"+role+"-"+namespace, "["+namespace+"]"+role,
				namespace+"\u00e4"+role, namespace, 5, nil))
		}
		claims[name] = permissions
		if c.chance(20) {
			claims[name] = pick[any](c, "a:read", nil, object{})
		}
		token := jwt.NewWithClaims(signer.method, claims)
		token.Header["kid"] = signer.id
		if c.chance(30) {
			token.Header["kid"] = pick[any](c, nil, 3, "")
		}
		if c.chance(30) {
			delete(token.Header, "kid")
		}
		text, err := token.SignedString(signer.key)
		check(err)
		if c.chance(8) {
			text = c.damage(text)
		}
		header := pick(c, "Bearer ", "Bearer ", "Bearer ", "bearer ", "BEARER ") + text
		if c.chance(20) {
			header = pick(c, "", text, "Basic "+text, "Bearer  "+text, "Bearer", "Bearer ", " Bearer "+text)
		}
		pattern := pick(c, patterns...)
		cfg := &config.Authorization{PermissionsClaimName: configured, PermissionsRegex: pattern,
			JWTKeyProvider: config.JWTKeyProvider{KeySourceURIs: []string{"file://" + file}}}
		logger := log.NewNoopLogger()
		provider := authorization.NewDefaultTokenKeyProvider(cfg, logger)
		result, err := authorization.NewDefaultJWTClaimMapper(provider, cfg, logger).GetClaims(
			&authorization.AuthInfo{AuthToken: header, Audience: audience})
		provider.Close()
		var out any
		if err == nil {
			namespaces := object{}
			for namespace, role := range result.Namespaces {
				namespaces[namespace] = fmt.Sprintf("Role(%d)", role)
			}
			out = []any{result.AuthType, result.Subject, fmt.Sprintf("Role(%d)", result.System), namespaces}
		}
		c.emit("claims", []any{string(set), header, audience, configured, pattern}, out)
	}
}

const base64Digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

// damage changes a token. Unused bits at the end do not matter to Go.
func (c *cases) damage(token string) string {
	last := strings.IndexByte(base64Digits, token[len(token)-1])
	switch c.IntN(5) {
	case 0, 1:
		// The next digit may only differ in unused bits.
		return token[:len(token)-1] + string(base64Digits[(last+1)%64])
	case 2:
		return token + pick(c, "A", "=", "==", ".", ".x", "+")
	case 3:
		return token[:c.IntN(len(token))]
	default:
		i := c.IntN(len(token))
		return token[:i] + string(base64Digits[c.IntN(64)]) + token[i+1:]
	}
}
