// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bytes"
	"net/url"
	"os"
	"sort"
	"strings"
)

// Child output is untrusted third-party diagnostics. Keep it bounded in memory,
// redact before writing any log, and omit incomplete lines at the buffer limit.
type diagnostics struct {
	buf       bytes.Buffer
	truncated bool
	backupURI string
}

func (d *diagnostics) Write(p []byte) (int, error) {
	n := len(p)
	remain := (64 << 10) - d.buf.Len()
	d.truncated = d.truncated || n > remain
	d.buf.Write(p[:min(n, remain)])
	return n, nil
}

func (d *diagnostics) safe() []byte {
	b := d.buf.Bytes()
	if d.truncated {
		b = b[:bytes.LastIndexByte(b, '\n')+1]
	}
	secrets := []string{d.backupURI}
	collect := func(raw string) {
		u, err := url.Parse(raw)
		if err != nil {
			return
		}
		if u.User != nil {
			pass, _ := u.User.Password()
			secrets = append(secrets, pass, u.User.Username())
		}
		for key, values := range u.Query() {
			for _, part := range []string{"password", "secret", "key", "token", "access", "sig", "credential", "endpoint"} {
				if strings.Contains(strings.ToLower(key), part) {
					secrets = append(secrets, values...)
					break
				}
			}
		}
	}
	collect(d.backupURI)
	if u, err := url.Parse(d.backupURI); err == nil {
		for key, values := range u.Query() {
			if strings.Contains(strings.ToLower(key), "endpoint") {
				for _, v := range values {
					collect(v)
				}
			}
		}
	}
	for _, key := range []string{"DFS_S3_KEY_ID", "DFS_S3_SECRET_KEY", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
		secrets = append(secrets, os.Getenv(key))
	}
	var patterns []string
	for _, secret := range secrets {
		if secret != "" {
			patterns = append(patterns, secret, url.QueryEscape(secret), url.PathEscape(secret))
		}
	}
	sort.Slice(patterns, func(i, j int) bool { return len(patterns[i]) > len(patterns[j]) })
	pairs := make([]string, 0, 2*len(patterns))
	for _, p := range patterns {
		pairs = append(pairs, p, "[REDACTED]")
	}
	return []byte(strings.NewReplacer(pairs...).Replace(string(b)))
}
