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
	"fmt"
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
	maxTasksPerBatch      = 4
	cleanupBatchInterval  = 100 * time.Millisecond
	clearSafepointTimeout = 10 * time.Second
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
	// Batch deletes outside the lock so PD cannot stall create or resume.
	ready     []protection
	retry     []protection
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
	if serviceID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waiting[changefeedID] = append(c.waiting[changefeedID], protection{
		keyspaceID: keyspaceID, serviceID: serviceID, addedEpoch: c.updateEpoch,
		// PD installed this protection before handoff and it is never renewed.
		expiresAt: time.Now().Add(time.Duration(gc.ChangefeedTemporaryGCTTL) * time.Second),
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
	// Back off failed attempts until the next GC tick. A failing PD
	// request must not block newly ready attempts or create a busy loop.
	c.ready = append(c.ready, c.retry...)
	c.retry = nil
	c.ready = slices.DeleteFunc(c.ready, expired)
	if len(c.ready) > 0 {
		c.trigger()
	}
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
	count := len(c.ready) + len(c.retry)
	for _, tasks := range c.waiting {
		count += len(tasks)
	}
	return count
}

func (c *Cleaner) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.triggerCh:
		}
		c.tryClearEnsureGCSafepoint(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(cleanupBatchInterval):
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
	} else {
		c.trigger()
	}
	return tasks
}

func (c *Cleaner) tryClearEnsureGCSafepoint(ctx context.Context) {
	tasks := c.takeReady()
	defer clear(tasks)
	for _, task := range tasks {
		if ctx.Err() != nil {
			return
		}
		childCtx, cancel := context.WithTimeout(ctx, clearSafepointTimeout)
		err := gc.UnifyDeleteGcSafepoint(childCtx, c.pdClient, task.keyspaceID, task.serviceID)
		cancel()
		if err != nil && ctx.Err() == nil && time.Now().Before(task.expiresAt) {
			c.mu.Lock()
			c.retry = append(c.retry, task)
			c.mu.Unlock()
			log.Warn("failed to delete temporary gc protection, will retry on next gc tick",
				zap.Uint32("keyspaceID", task.keyspaceID), zap.String("serviceID", task.serviceID),
				zap.String("errorType", fmt.Sprintf("%T", err)))
		}
	}
}
