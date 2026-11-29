// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestTypeOf(t *testing.T) {
	cases := []struct {
		raw  string
		want Kind
	}{
		{"kafka://127.0.0.1:9092/t", KindKafka},
		{"kafka+ssl://127.0.0.1:9092/t", KindKafka},
		{"pulsar://127.0.0.1:6650/persistent://a/b/c", KindPulsar},
		{"pulsar+ssl://127.0.0.1:6651/persistent://a/b/c", KindPulsar},
		{"pulsar+http://127.0.0.1:8080/persistent://a/b/c", KindPulsar},
		{"pulsar+https://127.0.0.1:8443/persistent://a/b/c", KindPulsar},
		{"file:///tmp/out", KindStorage},
		{"local:///tmp/out", KindStorage},
		{"s3://bucket/prefix", KindStorage},
		{"ks3://bucket/prefix", KindStorage},
		{"oss://bucket/prefix", KindStorage},
		{"gcs://bucket/prefix", KindStorage},
		{"gs://bucket/prefix", KindStorage},
		{"azblob://container/prefix", KindStorage},
		{"azure://container/prefix", KindStorage},
	}

	for _, tc := range cases {
		u, err := url.Parse(tc.raw)
		require.NoError(t, err)
		require.Equal(t, tc.want, TypeOf(u), tc.raw)
	}
}

func TestPulsarAuthentication(t *testing.T) {
	user := "alice"
	pass := "secret"
	token := "tok-cfg"
	cert := "/tmp/cert.pem"
	key := "/tmp/key.pem"

	// Basic auth from config and URI override.
	auth, err := pulsarAuthentication(url.Values{}, config.PulsarConfig{
		BasicUserName: &user,
		BasicPassword: &pass,
	})
	require.NoError(t, err)
	require.NotNil(t, auth)

	auth, err = pulsarAuthentication(url.Values{
		"basic-user-name": {"bob"},
		"basic-password":  {"pw"},
	}, config.PulsarConfig{})
	require.NoError(t, err)
	require.NotNil(t, auth)

	// Partial basic auth fails.
	_, err = pulsarAuthentication(url.Values{"basic-user-name": {"bob"}}, config.PulsarConfig{})
	require.Error(t, err)

	// Token, token-file, mTLS, and OAuth2 succeed independently.
	for _, tc := range []struct {
		query url.Values
		cfg   config.PulsarConfig
	}{
		{url.Values{}, config.PulsarConfig{AuthenticationToken: &token}},
		{url.Values{"token-from-file": {"/tmp/tok"}}, config.PulsarConfig{}},
		{url.Values{}, config.PulsarConfig{AuthTLSCertificatePath: &cert, AuthTLSPrivateKeyPath: &key}},
		{url.Values{
			"oauth2-issuer-url":  {"https://issuer"},
			"oauth2-private-key": {"/tmp/key.json"},
			"oauth2-client-id":   {"cid"},
			"oauth2-audience":    {"aud"},
		}, config.PulsarConfig{}},
	} {
		a, err := pulsarAuthentication(tc.query, tc.cfg)
		require.NoError(t, err)
		require.NotNil(t, a)
	}

	// Multiple configured authentication methods fail.
	_, err = pulsarAuthentication(url.Values{"basic-user-name": {"bob"}, "basic-password": {"pw"}}, config.PulsarConfig{
		AuthenticationToken: &token,
	})
	require.Error(t, err)
}

func writeTestCertPair(t *testing.T, dir, name string) (string, string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
		KeyUsage:     x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)

	certPath := filepath.Join(dir, name+".crt")
	keyPath := filepath.Join(dir, name+".key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath
}

func TestKafkaTLSConfig(t *testing.T) {
	dir := t.TempDir()
	caPath, _ := writeTestCertPair(t, dir, "ca")
	certPath, keyPath := writeTestCertPair(t, dir, "client")

	plainURI, err := url.Parse("kafka://127.0.0.1:9092/t")
	require.NoError(t, err)
	cfg, err := kafkaTLSConfig(plainURI)
	require.NoError(t, err)
	require.Nil(t, cfg)

	caURI, err := url.Parse("kafka://127.0.0.1:9092/t?ca=" + url.QueryEscape(caPath) + "&cert=" + url.QueryEscape(certPath) + "&key=" + url.QueryEscape(keyPath))
	require.NoError(t, err)
	cfg, err = kafkaTLSConfig(caURI)
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.NotNil(t, cfg.RootCAs)
	require.NotNil(t, cfg.GetClientCertificate)

	certOnlyURI, err := url.Parse("kafka://127.0.0.1:9092/t?cert=" + url.QueryEscape(certPath) + "&key=" + url.QueryEscape(keyPath))
	require.NoError(t, err)
	cfg, err = kafkaTLSConfig(certOnlyURI)
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.Nil(t, cfg.RootCAs)
	require.Len(t, cfg.Certificates, 1)

	partialURI, err := url.Parse("kafka://127.0.0.1:9092/t?ca=" + url.QueryEscape(caPath) + "&cert=" + url.QueryEscape(certPath))
	require.NoError(t, err)
	_, err = kafkaTLSConfig(partialURI)
	require.Error(t, err)
}
