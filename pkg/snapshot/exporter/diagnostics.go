// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bytes"
	"net/url"
	"os"
	"strings"

	"github.com/pingcap/ticdc/pkg/util"
)

// Child output is untrusted third-party diagnostics. Keep it bounded in memory,
// redact before writing any log, and omit incomplete lines at the buffer limit.
type diagnostics struct {
	bytes.Buffer
	backupURI string
}

func (d *diagnostics) Write(p []byte) (int, error) {
	n := len(p)
	if remain := (64 << 10) - d.Len(); remain > 0 {
		d.Buffer.Write(p[:min(len(p), remain)])
	}
	return n, nil
}

func (d *diagnostics) safe() []byte {
	b := d.Bytes()
	end := bytes.LastIndexByte(b, '\n')
	if end < 0 {
		return nil
	}
	text := string(b[:end+1])
	text = strings.ReplaceAll(text, d.backupURI, util.MaskSensitiveDataInURI(d.backupURI))
	var secrets []string
	if uri, err := url.Parse(d.backupURI); err == nil {
		if uri.User != nil {
			if p, ok := uri.User.Password(); ok {
				secrets = append(secrets, p)
			}
		}
		for key, values := range uri.Query() {
			for _, s := range []string{"password", "secret", "key", "token", "access", "signature", "credential"} {
				if strings.Contains(strings.ToLower(key), s) {
					secrets = append(secrets, values...)
					break
				}
			}
		}
	}
	for _, key := range []string{"DFS_S3_KEY_ID", "DFS_S3_SECRET_KEY", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
		secrets = append(secrets, os.Getenv(key))
	}
	for _, secret := range secrets {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[REDACTED]")
			text = strings.ReplaceAll(text, url.QueryEscape(secret), "[REDACTED]")
		}
	}
	return []byte(text)
}
