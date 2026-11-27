package election_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/Prashantbhati7/job-scheduler/go-scheduler/internal/election"
)


func etcdEndpoint() string {
	if ep := os.Getenv("ETCD_ENDPOINTS"); ep != "" {
		return ep
	}
	return "localhost:2379"
}

// newTestClient creates an etcd client and skips the test if etcd is unreachable.
func newTestClient(t *testing.T) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdEndpoint()},
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Skipf("etcd unavailable (%v) — skipping integration test", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := cli.Status(ctx, etcdEndpoint()); err != nil {
		_ = cli.Close()
		t.Skipf("etcd unreachable (%v) — skipping integration test", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// uniqueKey returns an election key that is unique per test run to avoid cross-test interference when tests run in parallel.
func uniqueKey(name string) string {
	return fmt.Sprintf("/test/election/%s/%d", name, time.Now().UnixNano())
}

// Test 1: Single elector wins immediately 
func TestSingleElectorWins(t *testing.T) {
	cli := newTestClient(t)
	key := uniqueKey("single")

	elector := election.New(cli, key, "node-1", 5)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := elector.Campaign(ctx); err != nil {
		t.Fatalf("Campaign failed: %v", err)
	}
	if !elector.IsLeader() {
		t.Fatal("expected IsLeader() = true after winning campaign")
	}
	if err := elector.Resign(context.Background()); err != nil {
		t.Fatalf("Resign failed: %v", err)
	}
	if elector.IsLeader() {
		t.Fatal("expected IsLeader() = false after resign")
	}
}

// Test 2: Only one of two electors wins ---

// TestOnlyOneWins verifies that when two electors campaign concurrently, exactly one becomes leader at a time.
func TestOnlyOneWins(t *testing.T) {
	cli1 := newTestClient(t)
	cli2 := newTestClient(t)
	key := uniqueKey("two-electors")

	e1 := election.New(cli1, key, "node-1", 5)
	e2 := election.New(cli2, key, "node-2", 5)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := e1.Campaign(ctx); err != nil {
		t.Fatalf("e1 Campaign failed: %v", err)
	}
	if !e1.IsLeader() {
		t.Fatal("e1 should be leader")
	}
	var wg sync.WaitGroup
	wg.Add(1)
	var e2Err error
	go func() {
		defer wg.Done()
		e2Err = e2.Campaign(ctx)
	}()

	time.Sleep(300 * time.Millisecond)
	if e2.IsLeader() {
		t.Error("e2 must NOT be leader while e1 holds the lease")
	}

	if err := e1.Resign(context.Background()); err != nil {
		t.Fatalf("e1 Resign failed: %v", err)
	}

	wg.Wait()
	if e2Err != nil {
		t.Fatalf("e2 Campaign returned error: %v", e2Err)
	}
	if !e2.IsLeader() {
		t.Fatal("e2 should be leader after e1 resigned")
	}

	_ = e2.Resign(context.Background())
}

// --- Test 3: Standby takes over after leader's session expires ---

func TestStandbyTakesOverOnExpiry(t *testing.T) {
	cli1 := newTestClient(t)
	cli2 := newTestClient(t)
	key := uniqueKey("expiry")

	const shortTTL = 3 // seconds

	e1 := election.New(cli1, key, "leader", shortTTL)
	e2 := election.New(cli2, key, "standby", shortTTL)

	leaderCtx, leaderCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer leaderCancel()

	standbyCtx, standbyCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer standbyCancel()

	// e1 becomes leader.
	if err := e1.Campaign(leaderCtx); err != nil {
		t.Fatalf("e1 Campaign failed: %v", err)
	}
	t.Log("e1 is leader")

	// e2 starts campaigning in background (will block until e1 vacates).
	var wg sync.WaitGroup
	wg.Add(1)
	var e2Err error
	go func() {
		defer wg.Done()
		e2Err = e2.Campaign(standbyCtx)
	}()

	// Simulate crash: cancel e1's context so its keepalive stops, then wait
	// for the TTL to expire.
	time.Sleep(200 * time.Millisecond)
	leaderCancel() // drops e1's keepalive goroutine

	// Wait for e2 to win (up to shortTTL + 2 s buffer).
	wg.Wait()
	if e2Err != nil {
		t.Fatalf("e2 Campaign error: %v", e2Err)
	}
	if !e2.IsLeader() {
		t.Fatal("standby (e2) should have become leader after e1's lease expired")
	}
	t.Logf("e2 took over as leader after e1 session expiry (TTL=%ds)", shortTTL)

	_ = e2.Resign(context.Background())
}

// --- Test 4: LeaderCh emits correct values ---

func TestLeaderCh(t *testing.T) {
	cli := newTestClient(t)
	key := uniqueKey("leaderchan")

	elector := election.New(cli, key, "node-ch", 5)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := elector.Campaign(ctx); err != nil {
		t.Fatalf("Campaign failed: %v", err)
	}

	select {
	case v := <-elector.LeaderCh():
		if !v {
			t.Fatal("expected true on LeaderCh after winning")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("LeaderCh did not receive true within 1s")
	}

	if err := elector.Resign(context.Background()); err != nil {
		t.Fatalf("Resign failed: %v", err)
	}

	select {
	case v := <-elector.LeaderCh():
		if v {
			t.Fatal("expected false on LeaderCh after resign")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("LeaderCh did not receive false within 1s after resign")
	}
}

