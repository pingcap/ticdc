//go:build !linux

// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import "os/exec"

func configureProcess(cmd *exec.Cmd) {}
