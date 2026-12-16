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
// See the License for the specific language governing permissions and
// limitations under the License.

package gccleaner

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
)

const (
	maxTasksPerBatch       = 4
	cleanupBatchInterval   = 100 * time.Millisecond
	clearSafepointTimeout  = 10 * time.Second
	maxCleanerBackoffDelay = 30 * time.Second
)

type protection struct {
	keyspaceID uint32
	serviceID  string
	addedEpoch uint64
	expiresAt  time.Time
}

// Cleaner releases temporary create and resume protection after the coordinator
// takes over or the changefeed is removed. Each attempt has a unique service ID.
type Cleaner struct {
	pdClient pd.Client

	mu          sync.Mutex
	updateEpoch uint64
	waiting     map[common.ChangeFeedID][]protection
	// Once an attempt is safe to delete, later resumes use independent IDs.
	// Keep it ready across batches and retries without rescanning waiting.
	ready     []protection
	triggerCh chan struct{}
}

func New(pdClient pd.Client) *Cleaner {
	return &Cleaner{
		pdClient:  pdClient,
		waiting:   make(map[common.ChangeFeedID][]protection),
		triggerCh: make(chan struct{}, 1),
	}
}

func (c *Cleaner) Add(changefeedID common.ChangeFeedID, keyspaceID uint32, serviceID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waiting[changefeedID] = append(c.waiting[changefeedID], protection{
		keyspaceID: keyspaceID, serviceID: serviceID, addedEpoch: c.updateEpoch,
		// PD installed this protection before handoff and it is never renewed.
		expiresAt: time.Now().Add(time.Duration(gc.ChangefeedTemporaryGCTTL()) * time.Second),
	})
}

// OnChangefeedRemoved releases every tracked protection for the removed incarnation.
func (c *Cleaner) OnChangefeedRemoved(id common.ChangeFeedID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tasks := c.waiting[id]; len(tasks) > 0 {
		c.ready = append(c.ready, tasks...)
		delete(c.waiting, id)
		c.trigger()
	}
}

func (c *Cleaner) BeginGCTick() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateEpoch++

	// Bound the backlog even if PD cannot refresh or delete protections.
	now := time.Now()
	expired := func(task protection) bool { return !now.Before(task.expiresAt) }
	c.ready = slices.DeleteFunc(c.ready, expired)
	for id, tasks := range c.waiting {
		tasks = slices.DeleteFunc(tasks, expired)
		if len(tasks) == 0 {
			delete(c.waiting, id)
		} else {
			c.waiting[id] = tasks
		}
	}
}

// OnGCTickFinished releases only attempts that predate this tick and whose
// durable checkpoint is covered or no longer needs protection.
func (c *Cleaner) OnGCTickFinished(canRelease func(common.ChangeFeedID, uint32) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, tasks := range c.waiting {
		keep := tasks[:0]
		for _, task := range tasks {
			if task.addedEpoch < c.updateEpoch && canRelease(id, task.keyspaceID) {
				c.ready = append(c.ready, task)
			} else {
				keep = append(keep, task)
			}
		}
		clear(tasks[len(keep):])
		if len(keep) == 0 {
			delete(c.waiting, id)
		} else {
			c.waiting[id] = keep
		}
	}
	if len(c.ready) > 0 {
		c.trigger()
	}
}

func (c *Cleaner) trigger() {
	select {
	case c.triggerCh <- struct{}{}:
	default:
	}
}

// PendingLen returns the number of temporary protections excluding in-flight deletions.
func (c *Cleaner) PendingLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := len(c.ready)
	for _, tasks := range c.waiting {
		count += len(tasks)
	}
	return count
}

func (c *Cleaner) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.triggerCh:
		}
		delay := cleanupBatchInterval
		if c.tryClearEnsureGCSafepoint(ctx) {
			backoff = time.Second
		} else {
			delay = backoff
			backoff = min(backoff*2, maxCleanerBackoffDelay)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

func (c *Cleaner) takeReady() []protection {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := min(len(c.ready), maxTasksPerBatch)
	tasks := c.ready[:n:n]
	c.ready = c.ready[n:]
	if len(c.ready) == 0 {
		c.ready = nil
	}
	return tasks
}

// tryClearEnsureGCSafepoint processes one batch. Failed attempts go to the
// back of the queue so other keyspaces can make progress before the retry.
func (c *Cleaner) tryClearEnsureGCSafepoint(ctx context.Context) bool {
	tasks := c.takeReady()
	failed := tasks[:0]
	for _, task := range tasks {
		childCtx, cancel := context.WithTimeout(ctx, clearSafepointTimeout)
		err := gc.UnifyDeleteGcSafepoint(childCtx, c.pdClient, task.keyspaceID, task.serviceID)
		cancel()
		if err != nil {
			log.Warn("failed to delete temporary gc protection", zap.Uint32("keyspaceID", task.keyspaceID),
				zap.String("serviceID", task.serviceID), zap.Error(err))
			failed = append(failed, task)
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.ready = append(c.ready, failed...)
	clear(tasks)
	if len(c.ready) > 0 {
		c.trigger()
	}
	return len(failed) == 0
}
