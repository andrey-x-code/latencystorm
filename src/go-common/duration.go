package common

import (
	"fmt"
	"io"
	"sync"
	"time"
)

var durationBounds = [...]time.Duration{
	100 * time.Microsecond, time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond,
	50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	time.Second, 5 * time.Second, 30 * time.Second, 300 * time.Second,
}

// DurationHistogram хранит согласованный снимок длительностей для Prometheus.
type DurationHistogram struct {
	mu      sync.Mutex
	buckets [len(durationBounds) + 1]uint64
	seconds float64
}

// Observe добавляет одну длительность в корзину с включительной верхней границей.
func (histogram *DurationHistogram) Observe(elapsed time.Duration) {
	index := 0
	for index < len(durationBounds) && elapsed > durationBounds[index] {
		index++
	}
	histogram.mu.Lock()
	histogram.buckets[index]++
	histogram.seconds += elapsed.Seconds()
	histogram.mu.Unlock()
}

// Write экспортирует кумулятивные корзины в секундах без удержания блокировки при записи.
func (histogram *DurationHistogram) Write(writer io.Writer, name string) {
	histogram.mu.Lock()
	buckets, seconds := histogram.buckets, histogram.seconds
	histogram.mu.Unlock()
	fmt.Fprintf(writer, "# TYPE %s histogram\n", name)
	var count uint64
	for index, bound := range durationBounds {
		count += buckets[index]
		fmt.Fprintf(writer, "%s_bucket{le=\"%g\"} %d\n", name, bound.Seconds(), count)
	}
	count += buckets[len(durationBounds)]
	fmt.Fprintf(writer, "%s_bucket{le=\"+Inf\"} %d\n%s_count %d\n%s_sum %g\n", name, count, name, count, name, seconds)
}
