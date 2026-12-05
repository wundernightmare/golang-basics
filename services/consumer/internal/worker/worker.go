// Package worker applies task events from Kafka. It deduplicates event IDs to
// make at-least-once delivery idempotent.
package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/wundernightmare/golang-basics/libs/kafka"
)

// Event types the worker applies.
const (
	TaskCreated = "task.created"
	TaskUpdated = "task.updated"
	TaskDeleted = "task.deleted"
)

// DefaultDedupeSize is how many applied event ids are remembered when
// Options.DedupeSize is zero.
const DefaultDedupeSize = 10000

// Consumer is the lib dependency (satisfied by *libs/kafka.Consumer); the
// interface keeps the worker unit-testable without a broker.
type Consumer interface {
	Run(ctx context.Context, handler kafka.Handler) error
}

// Options tunes a [Worker].
type Options struct {
	// DedupeSize bounds the in-memory set of applied event ids (an LRU).
	// Default [DefaultDedupeSize].
	DedupeSize int
	// Inject, when set, runs before an event is applied; a non-nil error
	// is returned as the handler's (a transient failure unless wrapped with
	// kafka.Permanent). A test hook for exercising retries and the DLQ.
	Inject func(ctx context.Context, eventType string, msg kafka.Message) error
}

// Worker consumes task events until its context is cancelled.
type Worker struct {
	consumer Consumer
	log      *slog.Logger
	inject   func(context.Context, string, kafka.Message) error
	seen     *lru

	byType     *prometheus.CounterVec
	duplicates prometheus.Counter
	rejected   *prometheus.CounterVec
}

// New builds a Worker over consumer and registers its metrics on reg (typically
// the server's registry, so they appear on /metrics):
//
//	consumer_events_total{event_type}             events applied, by type
//	consumer_duplicates_total                     redeliveries skipped by event id
//	consumer_events_rejected_total{reason}        events rejected as permanent failures
//	                                              (undecodable|unknown_type); they go to the DLQ
func New(consumer Consumer, log *slog.Logger, reg prometheus.Registerer, opts Options) *Worker {
	if opts.DedupeSize <= 0 {
		opts.DedupeSize = DefaultDedupeSize
	}

	worker := &Worker{
		consumer: consumer,
		log:      log,
		inject:   opts.Inject,
		seen:     newLRU(opts.DedupeSize),
		byType: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "consumer_events_total",
			Help: "Task events applied, by event type.",
		}, []string{"event_type"}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_duplicates_total",
			Help: "Redelivered events skipped because their event id was already applied.",
		}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "consumer_events_rejected_total",
			Help: "Events rejected as permanent failures (dead-lettered), by reason (undecodable|unknown_type).",
		}, []string{"reason"}),
	}
	reg.MustRegister(worker.byType, worker.duplicates, worker.rejected)

	return worker
}

// Run drains the topic until ctx is cancelled (graceful shutdown → nil) or the
// consumer errors.
func (w *Worker) Run(ctx context.Context) error {
	w.log.InfoContext(ctx, "consumer worker started")
	return w.consumer.Run(ctx, w.Handle)
}

// taskEvent is the part of a task event the worker reads: ids and the type.
// It deliberately has no title or other user content, so none can reach a
// log line.
//
// The events of this repository's contract (libs/contracts/events) carry the
// task id as "id" and no event_type field: the relay sends the type as a
// header. "task_id", "task.id" and "event_type" in the payload are accepted
// too; nothing in this repository sends them.
type taskEvent struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	ID        string `json:"id"`
	TaskID    string `json:"task_id"`
	Task      *struct {
		ID string `json:"id"`
	} `json:"task"`
}

func (e taskEvent) taskID() string {
	switch {
	case e.ID != "":
		return e.ID
	case e.TaskID != "":
		return e.TaskID
	case e.Task != nil:
		return e.Task.ID
	}

	return ""
}

// Handle applies one event, using the event_type header, payload field, or
// task.created fallback. Invalid payloads and unknown types return
// [kafka.Permanent]; duplicate event IDs are acknowledged without reapplying.
// ctx includes the record span and event ID as request_id.
func (w *Worker) Handle(ctx context.Context, msg kafka.Message) error {
	var evt taskEvent
	if err := json.Unmarshal(msg.Value, &evt); err != nil {
		w.rejected.WithLabelValues("undecodable").Inc()
		return kafka.Permanent(fmt.Errorf("decode task event (%d bytes): %w", len(msg.Value), err))
	}

	eventType := evt.EventType
	if h, ok := msg.Header(kafka.HeaderEventType); ok {
		eventType = string(h)
	}

	if eventType == "" {
		eventType = TaskCreated
	}

	switch eventType {
	case TaskCreated, TaskUpdated, TaskDeleted:
	default:
		w.rejected.WithLabelValues("unknown_type").Inc()
		return kafka.Permanent(fmt.Errorf("unknown event type %q", truncate(eventType, 64)))
	}

	eventID := evt.EventID
	if h, ok := msg.Header(kafka.HeaderEventID); ok && len(h) > 0 {
		eventID = string(h)
	}

	if eventID != "" && w.seen.contains(eventID) {
		w.duplicates.Inc()
		w.log.InfoContext(ctx, "duplicate event skipped",
			"event_type", eventType, "event_id", eventID, "partition", msg.Partition, "offset", msg.Offset)

		return nil
	}

	if w.inject != nil {
		if err := w.inject(ctx, eventType, msg); err != nil {
			return err
		}
	}

	// Applying the event is where a real worker would call a downstream
	// system (index, notify, project); this one counts it. Remember the id
	// only once it is applied, so a failed attempt is retried, not skipped.
	if eventID != "" {
		w.seen.add(eventID)
	}

	w.byType.WithLabelValues(eventType).Inc()
	w.log.InfoContext(ctx, "task event applied",
		"event_type", eventType, "event_id", eventID, "task_id", evt.taskID(),
		"bytes", len(msg.Value), "partition", msg.Partition, "offset", msg.Offset, "attempt", msg.Attempt)

	return nil
}

// truncate cuts s to at most n bytes for an error message. The type comes
// from a record header — bytes anyone can publish.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}

	return strings.ToValidUTF8(s[:n], "") // never cut a rune in half
}
