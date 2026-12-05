// Package outbox writes each change and event in one transaction ([Enqueue]),
// then relays pending events to Kafka. Delivery is at least once; consumers
// deduplicate event_id.
//
// One locked relay publishes in insertion order and stops at outages. Rejected
// records retry without blocking later events and stop after OUTBOX_MAX_ATTEMPTS.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/propagation"
)

// Event types written by the tasks service.
const (
	TypeTaskCreated = "task.created"
	TypeTaskUpdated = "task.updated"
	TypeTaskDeleted = "task.deleted"
)

// Event is one outbox row to write.
type Event struct {
	ID          string // event id (UUID); NewID mints one
	AggregateID string // the task id: the Kafka record key
	Type        string // TypeTask*
	Payload     []byte // the event JSON (a libs/contracts/events type)
}

// NewID returns a fresh event id.
func NewID() string { return uuid.NewString() }

// Execer is the part of a pgx transaction [Enqueue] needs.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Enqueue writes e to the outbox inside tx — the caller's transaction, the
// one that makes the change e describes. The trace context of ctx (the
// request's span) is stored with the row through prop, so the relay (built
// with the same propagator) can publish the record as part of the request's
// trace however much later it runs.
func Enqueue(ctx context.Context, prop propagation.TextMapPropagator, tx Execer, e Event) error {
	carrier := propagation.MapCarrier{}
	prop.Inject(ctx, carrier)

	headers, err := json.Marshal(carrier)
	if err != nil {
		return fmt.Errorf("outbox: encode headers: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (event_id, aggregate_id, event_type, payload, headers) VALUES ($1, $2, $3, $4, $5)`,
		e.ID, e.AggregateID, e.Type, e.Payload, headers); err != nil {
		return fmt.Errorf("outbox: enqueue %s %s: %w", e.Type, e.AggregateID, err)
	}

	return nil
}
