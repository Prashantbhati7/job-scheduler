package redis_test

import (
	"context"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/Prashantbhati7/job-scheduler/go-scheduler/internal/redis"
)

func setupTestRedis(t *testing.T) (*goredis.Client, *redis.RedisLocker) {
	client := goredis.NewClient(&goredis.Options{
		Addr: "localhost:6379",
		DB:   15, // Use test database 15
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("skipping Redis integration test: Redis not reachable on localhost:6379 (%v)", err)
	}

	_ = client.FlushDB(ctx).Err()
	locker := redis.NewLocker(client)
	return client, locker
}

func TestRedisLocker_TryLockAndRelease(t *testing.T) {
	client, locker := setupTestRedis(t)
	defer client.Close()

	ctx := context.Background()
	key := "lock:run:11111111-1111-1111-1111-111111111111"
	worker1 := "worker-1"
	worker2 := "worker-2"
	ttl := 10 * time.Second

	// Worker 1 acquires lock
	acquired, err := locker.TryLock(ctx, key, worker1, ttl)
	if err != nil || !acquired {
		t.Fatalf("expected worker 1 to acquire lock, got acquired=%v, err=%v", acquired, err)
	}

	// Worker 2 attempts to acquire same lock -> should fail
	acquired, err = locker.TryLock(ctx, key, worker2, ttl)
	if err != nil {
		t.Fatalf("unexpected error when worker 2 attempts lock: %v", err)
	}
	if acquired {
		t.Fatalf("expected worker 2 to fail acquiring lock, but acquired=true")
	}

	// Worker 2 tries to release Worker 1's lock -> should fail with ErrLockNotHeld
	err = locker.Release(ctx, key, worker2)
	if err == nil {
		t.Fatalf("expected error when worker 2 tries to release worker 1's lock, got nil")
	}

	// Worker 1 releases lock -> succeeds
	err = locker.Release(ctx, key, worker1)
	if err != nil {
		t.Fatalf("expected worker 1 to release lock cleanly, got %v", err)
	}

	// Now Worker 2 can acquire lock
	acquired, err = locker.TryLock(ctx, key, worker2, ttl)
	if err != nil || !acquired {
		t.Fatalf("expected worker 2 to acquire lock after release, got acquired=%v, err=%v", acquired, err)
	}
}

func TestRedisLocker_Renew(t *testing.T) {
	client, locker := setupTestRedis(t)
	defer client.Close()

	ctx := context.Background()
	key := "lock:run:22222222-2222-2222-2222-222222222222"
	worker1 := "worker-1"
	worker2 := "worker-2"
	ttl := 2 * time.Second

	// Acquire lock
	acquired, err := locker.TryLock(ctx, key, worker1, ttl)
	if err != nil || !acquired {
		t.Fatalf("failed to acquire lock: %v", err)
	}

	// Another worker cannot renew
	renewed, err := locker.Renew(ctx, key, worker2, 5*time.Second)
	if err != nil {
		t.Fatalf("unexpected err during renew: %v", err)
	}
	if renewed {
		t.Fatalf("expected worker 2 to fail renew, but got true")
	}

	// Wait 500ms
	time.Sleep(500 * time.Millisecond)

	// Worker 1 renews for 3 seconds
	renewed, err = locker.Renew(ctx, key, worker1, 3*time.Second)
	if err != nil || !renewed {
		t.Fatalf("expected worker 1 to renew lock, got renewed=%v, err=%v", renewed, err)
	}

	// Wait 2.2 seconds (total 2.7s elapsed: beyond initial 2s, but within renewed 3s)
	time.Sleep(2200 * time.Millisecond)

	// Since it was renewed for 3s at t=0.5s (expires at t=3.5s), it should STILL be locked at t=2.7s!
	acquired, _ = locker.TryLock(ctx, key, worker2, ttl)
	if acquired {
		t.Fatalf("lock expired prematurely; renewal did not work")
	}
}
