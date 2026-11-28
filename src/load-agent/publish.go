package main

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	contracts "github.com/andrey-x-code/latencystorm/contracts/go/gen/latencystorm/v1"
	common "github.com/andrey-x-code/latencystorm/src/go-common"
	"github.com/andrey-x-code/latencystorm/src/load-agent/internal/engine"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var errLeaseExpired = errors.New("lease expired")

// agentMetrics хранит агрегаты процесса и ссылку на текущий буфер публикации.
type agentMetrics struct {
	engine                     engine.Metrics
	mu                         sync.Mutex
	queue                      <-chan *contracts.ResultBatch
	published, failed, dropped atomic.Uint64
}

// setQueue обновляет источник метрики размера буфера на время назначения.
func (metrics *agentMetrics) setQueue(queue <-chan *contracts.ResultBatch) {
	metrics.mu.Lock()
	metrics.queue = queue
	metrics.mu.Unlock()
}

// write выводит состояние генерации и доставки без меток назначения.
func (metrics *agentMetrics) write(writer io.Writer) {
	metrics.mu.Lock()
	depth := len(metrics.queue)
	metrics.mu.Unlock()
	metrics.engine.Write(writer)
	common.Metric(writer, "latencystorm_generator_queue_size", "gauge", depth)
	common.Metric(writer, "latencystorm_generator_published_total", "counter", metrics.published.Load())
	common.Metric(writer, "latencystorm_generator_publish_errors_total", "counter", metrics.failed.Load())
	common.Metric(writer, "latencystorm_generator_queue_dropped_total", "counter", metrics.dropped.Load())
}

// launchAssignment владеет движком и очередью Kafka до ограниченного завершения доставки.
func launchAssignment(runCtx, agentCtx context.Context, start time.Time, assignment remoteAssignment, agentID string,
	writer *kafka.Writer, metrics *agentMetrics,
	started chan<- *contracts.AssignmentStarted, finished chan<- *contracts.AssignmentFinished) chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		prepare := assignment.prepare
		generation := engine.NewMeasured(&metrics.engine)
		log := common.Logger("load-agent").With(
			"runId", prepare.RunId,
			"assignmentId", prepare.AssignmentId,
			"agentId", agentID,
		)
		log.Info("assignment accepted for execution")
		result := make(chan engine.Result, 1)
		go func() {
			timer := time.NewTimer(time.Until(start))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-runCtx.Done():
			}
			value, _ := generation.RunScheduled(runCtx, assignment.config, start, func(actual time.Time) {
				started <- &contracts.AssignmentStarted{RunId: prepare.RunId, AssignmentId: prepare.AssignmentId,
					ActualStartAt: timestamppb.New(actual)}
			})
			result <- value
		}()

		delivery, cancel := context.WithCancel(agentCtx)
		defer cancel()
		queue := make(chan *contracts.ResultBatch, 63)
		metrics.setQueue(queue)
		defer metrics.setQueue(nil)
		published := make(chan deliveryOutcome, 1)
		var sequence uint64
		var dropped bool
		go func() {
			var deliveryLost, finalPublished bool
			for batch := range queue {
				batch.MeasurementsLost = batch.MeasurementsLost || deliveryLost
				ok := publishBatch(delivery, writer, batch)
				if ok {
					metrics.published.Add(1)
				} else {
					metrics.failed.Add(1)
				}
				deliveryLost = deliveryLost || !ok
				finalPublished = batch.IsFinal && ok
			}
			published <- deliveryOutcome{lost: deliveryLost, finalPublished: finalPublished}
		}()
		for interval := range generation.Intervals() {
			sequence++
			batch := resultBatch(prepare, agentID, sequence, interval)
			batch.MeasurementsLost = dropped
			if len(queue) >= cap(queue)-1 {
				metrics.dropped.Add(1)
				dropped = true
				continue
			}
			queue <- batch
		}
		value := <-result
		state := contracts.AssignmentState_ASSIGNMENT_STATE_COMPLETED
		var reason contracts.FailureReason
		if value.Stopped {
			state = contracts.AssignmentState_ASSIGNMENT_STATE_STOPPED
			if errors.Is(context.Cause(runCtx), errLeaseExpired) {
				state = contracts.AssignmentState_ASSIGNMENT_STATE_FAILED
				reason = contracts.FailureReason_FAILURE_REASON_LEASE_EXPIRED
			}
		}
		deadline := time.AfterFunc(30*time.Second, cancel)
		defer deadline.Stop()
		sequence++
		final := resultBatch(prepare, agentID, sequence, value.Final)
		final.IsFinal = true
		final.MeasurementsLost = dropped || value.MeasurementsLost
		final.Summary = &contracts.AssignmentSummary{State: state, FailureReason: reason,
			GenerationStoppedAt: timestamppb.New(value.GenerationStoppedAt), FinishedAt: timestamppb.New(value.FinishedAt),
			GenerationDurationUs: value.GenerationDurationUs}
		if value.ActualStartAt != nil {
			final.Summary.ActualStartAt = timestamppb.New(*value.ActualStartAt)
		}
		queue <- final
		close(queue)
		outcome := <-published
		log.Info("assignment finished", "state", state.String(), "finalBatchPublished", outcome.finalPublished,
			"measurementsLost", dropped || value.MeasurementsLost || outcome.lost)
		finished <- &contracts.AssignmentFinished{RunId: prepare.RunId, AssignmentId: prepare.AssignmentId,
			State: state, FailureReason: reason, GenerationStoppedAt: final.Summary.GenerationStoppedAt,
			FinishedAt: final.Summary.FinishedAt, FinalSequence: sequence,
			MeasurementsLost: dropped || value.MeasurementsLost || outcome.lost, FinalBatchPublished: outcome.finalPublished}
	}()
	return done
}

// deliveryOutcome передаёт владельцу очереди итог публикации после её закрытия.
type deliveryOutcome struct {
	lost           bool
	finalPublished bool
}

// publishBatch повторяет неизменяемый пакет с теми же ключом, sequence и временем.
func publishBatch(ctx context.Context, writer *kafka.Writer, batch *contracts.ResultBatch) bool {
	if ctx.Err() != nil {
		return false
	}
	payload, err := protojson.Marshal(batch)
	if err != nil || len(payload) > 256<<10 {
		return false
	}
	message := kafka.Message{Key: []byte(batch.AssignmentId), Value: payload, Time: batch.Interval.EndAt.AsTime(),
		Headers: []kafka.Header{{Key: "content-type", Value: []byte("application/json")}}}
	budget, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	backoff := 100 * time.Millisecond
	for budget.Err() == nil {
		call, cancel := context.WithTimeout(budget, 2*time.Second)
		err := writer.WriteMessages(call, message)
		cancel()
		if err == nil {
			return true
		}
		timer := time.NewTimer(backoff)
		select {
		case <-budget.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		backoff = min(2*backoff, time.Second)
	}
	return false
}

// resultBatch переводит дельту без потери точности uint64 и единиц гистограммы.
func resultBatch(prepare *contracts.PrepareAssignment, agentID string, sequence uint64, interval engine.Interval) *contracts.ResultBatch {
	histogram := func(value engine.Histogram) *contracts.LatencyHistogram {
		return &contracts.LatencyHistogram{LayoutId: value.LayoutID, BucketCounts: value.BucketCounts[:], OverflowCount: value.OverflowCount}
	}
	counters := interval.Counters
	batch := &contracts.ResultBatch{
		SchemaVersion: 1, RunId: prepare.RunId, AssignmentId: prepare.AssignmentId, AgentId: agentID, Sequence: sequence,
		Interval: &contracts.MeasurementInterval{StartAt: timestamppb.New(interval.StartAt), EndAt: timestamppb.New(interval.EndAt)},
		Counters: &contracts.RequestCounters{Scheduled: counters.Scheduled, Started: counters.Started, Skipped: counters.Skipped,
			Finished: counters.Finished, HttpResponses: counters.HTTPResponses, HttpErrors: counters.HTTPErrors,
			TransportErrors: counters.TransportErrors, Timeouts: counters.Timeouts, Cancelled: counters.Cancelled,
			ResponseBodyLimitExceeded: counters.ResponseBodyLimitExceeded},
		HttpLatency: histogram(interval.HTTPLatency), FailureLatency: histogram(interval.FailureLatency),
	}
	for code, count := range interval.HTTPStatusCounts {
		batch.HttpStatusCounts = append(batch.HttpStatusCounts, &contracts.HttpStatusCount{StatusCode: uint32(code), Count: count})
	}
	slices.SortFunc(batch.HttpStatusCounts, func(left, right *contracts.HttpStatusCount) int {
		return int(left.StatusCode) - int(right.StatusCode)
	})
	return batch
}
