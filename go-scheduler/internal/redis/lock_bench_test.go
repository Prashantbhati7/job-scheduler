package redis_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Prashantbhati7/job-scheduler/go-scheduler/internal/redis"
	goredis "github.com/redis/go-redis/v9"
)

func BenchmarkRedisLockLifecycle(b *testing.B) {
	client := goredis.NewClient(&goredis.Options{
		Addr: "localhost:6379",
		DB:   15,
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		b.Skip("Redis not available")
	}
	defer client.Close()

	locker := redis.NewLocker(client)
	owner := "benchmark-worker"
	ttl := 10 * time.Second

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("bench:lock:%d", i)
		ok, err := locker.TryLock(ctx, key, owner, ttl)
		if err != nil || !ok {
			b.Fatalf("TryLock failed: %v", err)
		}
		_ = locker.Release(ctx, key, owner)
	}
}

func BenchmarkRedisLockRenewal(b *testing.B) {
	client := goredis.NewClient(&goredis.Options{
		Addr: "localhost:6379",
		DB:   15,
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		b.Skip("Redis not available")
	}
	defer client.Close()

	locker := redis.NewLocker(client)
	owner := "benchmark-worker"
	key := "bench:lock:renew"
	ttl := 10 * time.Second

	_, _ = locker.TryLock(ctx, key, owner, ttl)
	defer locker.Release(ctx, key, owner)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		renewed, err := locker.Renew(ctx, key, owner, ttl)
		if err != nil || !renewed {
			b.Fatalf("Renew failed: %v", err)
		}
	}
}

