package nwws

import (
	"context"
	"sync"
	"testing"
	"time"
)

// staleWriteReqs takes requests from the writeReqs pool and counts those
// whose done channel still holds a result.
func staleWriteReqs() int {
	stale := 0
	for range 4096 {
		if r := writeReqs.Get().(*writeReq); len(r.done) > 0 {
			stale++
		}
	}
	return stale
}

// A queued Write whose ctx ends as the connection closes, which answers
// every queued request, returns the request to the pool without a result
// left in it. A stale result would answer the next Write to take the
// request, on any connection, before its frame was written.
func TestWithdrawAfterCloseLeavesNoStaleResult(t *testing.T) {
	for iter := range 40 {
		c, _ := startConn(t, true, testConfig())
		blocked := make(chan error, 1)
		go func() { blocked <- c.Write(context.Background(), MessageBinary, make([]byte, 32<<20)) }()
		for deadline := time.Now().Add(testTimeout); ; time.Sleep(time.Millisecond) {
			c.wmu.Lock()
			w := c.writing
			c.wmu.Unlock()
			if w {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the direct write did not start")
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() { _ = c.Write(ctx, MessageText, []byte("queued")) })
		}
		time.Sleep(5 * time.Millisecond) // the Writes are queued
		cancel()
		c.closeNow(ErrClosed)
		wg.Wait()
		<-blocked
		c.wait()
		if n := staleWriteReqs(); n > 0 {
			t.Fatalf("iteration %d: %d pooled write requests hold a stale result", iter, n)
		}
	}
}
