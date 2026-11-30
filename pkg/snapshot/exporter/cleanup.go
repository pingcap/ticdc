// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

// The controller's writer lock and joined subprocesses make startup the safe
// point to remove interrupted attempts. Published winners may precede their
// journal entry, so inspect every durable winner rather than only Job.Exports.
func (s *Runner) cleanupAttempts(id string, j Job) error {
	root := filepath.Join(s.Objects.Root, "br", id, "attempts")
	keep := make(map[string]bool)
	preserve := func(uri string) {
		if uri == "" {
			return
		}
		rel, err := filepath.Rel(root, uri)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return
		}
		parts := strings.Split(rel, string(os.PathSeparator))
		if len(parts) > 1 {
			keep[parts[0]] = true
		}
	}
	preserve(j.PlanRef.URI)
	winners, err := os.ReadDir(filepath.Join(s.Objects.Root, "br", id, "range-exports"))
	if err != nil && !os.IsNotExist(err) {
		return protocol.Wrap(err)
	}
	for _, entry := range winners {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(s.Objects.Root, "br", id, "range-exports", entry.Name())
		ref, err := protocol.Ref(path)
		if err != nil {
			return err
		}
		var ex protocol.Export
		if err = protocol.Read(ref, &ex); err != nil {
			return err
		}
		for _, chunk := range ex.Chunks {
			preserve(chunk.URI)
		}
	}
	attempts, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return protocol.Wrap(err)
	}
	for _, entry := range attempts {
		if !keep[entry.Name()] {
			if err = os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
				return protocol.Wrap(err)
			}
		}
	}
	return nil
}
