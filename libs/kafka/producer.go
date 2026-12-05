package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Producer sends concurrently with acknowledgements from every in-sync replica
// and idempotent partition ordering. Sends propagate W3C trace context.
// Construct with [NewProducer] and register [Producer.Collectors] for metrics.
type Producer struct {
	cl      ProducerClient
	cfg     Config
	log     *slog.Logger
	metrics *producerMetrics
	tel     telemetry

	closed    atomic.Bool
	closeOnce sync.Once
}

// NewProducer builds a producer from cfg with the linked provider (see
// [Driver]) and verifies broker connectivity (so a misconfigured broker or
// credential fails fast at boot; [WithLazyConnect] skips the check). The
// caller owns it and must call [Producer.Close]. A refused cfg is an error
// wrapping [ErrConfig].
func NewProducer(ctx context.Context, cfg Config, log *slog.Logger, opts ...Option) (*Producer, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	drv, err := mustDriver()
	if err != nil {
		return nil, err
	}

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("%w (producer): %w", ErrConfig, err)
	}

	client, err := drv.NewProducer(cfg, log)
	if err != nil {
		return nil, fmt.Errorf("kafka: new %s producer: %w", drv.Name(), err)
	}

	if applyOptions(opts).lazy {
		log.InfoContext(ctx, "kafka producer: boot-time broker check skipped (lazy connect)")
	} else if err := pingBrokers(ctx, client, cfg.DialTimeout); err != nil {
		client.Close()
		return nil, fmt.Errorf("kafka: producer: brokers unreachable: %w", err)
	}

	warnPlaintextSASL(ctx, cfg, log)
	log.InfoContext(ctx, "kafka producer ready", "provider", drv.Name(), "brokers", cfg.brokersString(),
		"default_topic", cfg.Topic, "security_protocol", cfg.SecurityProtocol, "sasl", cfg.SASLMechanism,
		"compression", cfg.CompressionType, "queue_max_kbytes", cfg.ProducerQueueMaxKBytes,
		"auto_topic_creation", cfg.AllowAutoTopicCreation)

	return &Producer{cl: client, cfg: cfg, log: log, metrics: newProducerMetrics(client.Stats, drv.Name()), tel: newTelemetry(opts)}, nil
}

func pingBrokers(ctx context.Context, client ProducerClient, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return client.Ping(ctx)
}

// Send waits for broker acknowledgement, KAFKA_PUBLISH_TIMEOUT, or ctx. Empty
// topics use Config.Topic; keys determine ordered partitions. Errors are
// *[SendError]. Cancellation during sending may still deliver the record, so
// retries can duplicate it. After Close, errors wrap [ErrClientClosed].
// An existing traceparent header supplies the parent; otherwise ctx does.
func (p *Producer) Send(ctx context.Context, msg Message) error {
	if msg.Topic == "" {
		msg.Topic = p.cfg.Topic
	}

	start := time.Now()

	var err error
	if p.closed.Load() {
		err = NewSendError(KindUnavailable, 0, ErrClientClosed)
	} else {
		err = send(ctx, p.tel, p.cl, p.cfg.PublishTimeout, msg)
	}

	p.metrics.send.observe(msg.Topic, start, err)

	if err != nil {
		return fmt.Errorf("kafka: send to %q: %w", msg.Topic, err)
	}

	p.log.DebugContext(ctx, "kafka record sent", "topic", msg.Topic, "bytes", len(msg.Value))

	return nil
}

// send traces and bounds producer and DLQ sends by budget plus one second of
// slack. An already-ended context prevents submission.
func send(ctx context.Context, tel telemetry, client ProducerClient, budget time.Duration, msg Message) error {
	msg.Headers = append([]Header(nil), msg.Headers...) // the caller's slice is not ours to grow

	parent := ctx
	if _, ok := headerValue(msg.Headers, HeaderTraceparent); ok {
		// The stored context wins over the caller's: it is the remote parent.
		parent = tel.prop.Extract(ctx, headerCarrier{&msg.Headers})
	}

	ctx, span := tel.tracer.Start(parent, "publish "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.operation.name", "publish"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.Int("messaging.message.body.size", len(msg.Value)),
		))
	defer span.End()

	tel.prop.Inject(ctx, headerCarrier{&msg.Headers})

	ctx, cancel := context.WithTimeout(ctx, budget+time.Second)
	defer cancel()

	err := ctx.Err()
	if err == nil {
		err = client.Send(ctx, msg)
	}

	if err != nil {
		var se *SendError
		if !errors.As(err, &se) {
			se = NewSendError(KindUnknown, 0, err)
			err = se
		}

		span.RecordError(err)
		span.SetStatus(codes.Error, se.Kind)
		span.SetAttributes(attribute.String("error.type", se.Kind))
	}

	return err
}

// ReadyCheck returns a readiness probe (a libs/httpx CheckFunc) that asks
// the brokers for metadata with a short timeout. After [Producer.Close] it
// fails with [ErrClientClosed].
func (p *Producer) ReadyCheck() func(ctx context.Context) error {
	check := readyCheck(p.cl)

	return func(ctx context.Context) error {
		if p.closed.Load() {
			return ErrClientClosed
		}

		return check(ctx)
	}
}

// readyTimeout bounds one readiness probe by itself, whatever deadline the
// caller's ctx carries. It is the default of libs/httpx's
// HEALTH_CHECK_TIMEOUT, which bounds the same probe from outside.
const readyTimeout = 3 * time.Second

func readyCheck(cl interface {
	Ping(ctx context.Context) error
},
) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, readyTimeout)
		defer cancel()

		if err := cl.Ping(ctx); err != nil {
			return fmt.Errorf("kafka brokers unreachable: %w", err)
		}

		return nil
	}
}

// Close flushes queued records (briefly) and shuts the client down. It is
// idempotent.
func (p *Producer) Close() {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		p.cl.Close()
	})
}

// warnPlaintextSASL logs the one insecure combination Validate allows: a
// password sent over an unencrypted connection.
func warnPlaintextSASL(ctx context.Context, cfg Config, log *slog.Logger) {
	if cfg.SecurityProtocol == "sasl_plaintext" && cfg.SASLMechanism == "PLAIN" {
		log.WarnContext(ctx, "kafka SASL PLAIN over sasl_plaintext sends the password in clear text; use sasl_ssl")
	}
}

// headerCarrier adapts record headers to the OTel propagator, so the W3C
// trace context travels in them (traceparent / tracestate).
type headerCarrier struct{ hs *[]Header }

func (c headerCarrier) Get(key string) string {
	v, _ := headerValue(*c.hs, key)
	return v
}

func (c headerCarrier) Set(key, value string) {
	for i, h := range *c.hs {
		if h.Key == key {
			(*c.hs)[i].Value = []byte(value)
			return
		}
	}

	*c.hs = append(*c.hs, Header{Key: key, Value: []byte(value)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, len(*c.hs))
	for i, h := range *c.hs {
		keys[i] = h.Key
	}

	return keys
}

var _ propagation.TextMapCarrier = headerCarrier{}
