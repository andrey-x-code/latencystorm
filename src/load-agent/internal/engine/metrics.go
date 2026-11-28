package engine

import (
	"io"
	"sync/atomic"

	common "github.com/andrey-x-code/latencystorm/src/go-common"
)

// Metrics накапливает показатели планировщика независимо от доставки пакетов.
type Metrics struct {
	targetRPS, active, started, finished atomic.Uint64
	late, limited                        atomic.Uint64
	httpErrors, transport, timeouts      atomic.Uint64
	cancelled, bodyLimit                 atomic.Uint64
	latency, failures, lag               common.DurationHistogram
}

// NewMeasured создаёт движок с экспортом метрик на протяжении назначения.
func NewMeasured(metrics *Metrics) *Engine {
	engine := New()
	engine.metrics = metrics
	return engine
}

// Write экспортирует счётчики процесса и текущие значения генератора.
func (metrics *Metrics) Write(writer io.Writer) {
	const prefix = "latencystorm_generator_"
	common.Metric(writer, prefix+"target_rps", "gauge", metrics.targetRPS.Load())
	common.Metric(writer, prefix+"active_requests", "gauge", metrics.active.Load())
	common.Metric(writer, prefix+"started_total", "counter", metrics.started.Load())
	common.Metric(writer, prefix+"finished_total", "counter", metrics.finished.Load())
	common.Metric(writer, prefix+"skipped_late_total", "counter", metrics.late.Load())
	common.Metric(writer, prefix+"skipped_concurrency_total", "counter", metrics.limited.Load())
	common.Metric(writer, prefix+"http_errors_total", "counter", metrics.httpErrors.Load())
	common.Metric(writer, prefix+"transport_errors_total", "counter", metrics.transport.Load())
	common.Metric(writer, prefix+"timeouts_total", "counter", metrics.timeouts.Load())
	common.Metric(writer, prefix+"cancelled_total", "counter", metrics.cancelled.Load())
	common.Metric(writer, prefix+"body_limit_total", "counter", metrics.bodyLimit.Load())
	metrics.latency.Write(writer, prefix+"http_duration_seconds")
	metrics.failures.Write(writer, prefix+"failure_duration_seconds")
	metrics.lag.Write(writer, prefix+"scheduler_lag_seconds")
}

// recordOutcome разделяет завершённые HTTP-ответы и транспортные исходы.
func (metrics *Metrics) recordOutcome(item outcome) {
	metrics.finished.Add(1)
	if item.kind == "" {
		metrics.latency.Observe(item.elapsed)
		if item.status >= 400 {
			metrics.httpErrors.Add(1)
		}
		return
	}
	metrics.failures.Observe(item.elapsed)
	switch item.kind {
	case "transport":
		metrics.transport.Add(1)
	case "timeout":
		metrics.timeouts.Add(1)
	case "cancelled":
		metrics.cancelled.Add(1)
	case "bodyLimit":
		metrics.bodyLimit.Add(1)
	}
}
