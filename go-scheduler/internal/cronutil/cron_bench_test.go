package cronutil_test

import (
	"testing"
	"time"

	"github.com/Prashantbhati7/job-scheduler/go-scheduler/internal/cronutil"
)

func BenchmarkParseExpr(b *testing.B) {
	expr := "0 0 * * 1-5"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := cronutil.ParseExpr(expr)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNextRunCalculation(b *testing.B) {
	expr := "*/5 * * * *"
	tz := "America/New_York"
	from := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := cronutil.NextRun(expr, tz, from)
		if err != nil {
			b.Fatal(err)
		}
	}
}

