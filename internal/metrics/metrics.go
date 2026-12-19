// Package metrics defines hookshot's Prometheus metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Metrics struct {
	EventsEnqueued  prometheus.Counter
	Attempts        *prometheus.CounterVec   // outcome=success|failure
	AttemptDuration *prometheus.HistogramVec // outcome=success|failure
	Deliveries      *prometheus.CounterVec   // result=succeeded|dead
	Retries         prometheus.Counter
	DeliveryLatency prometheus.Histogram // enqueue -> successful delivery
	QueueDepth      *prometheus.GaugeVec // status=pending|in_flight|dead
	LeasesReclaimed prometheus.Counter
	CircuitOpened   prometheus.Counter
	LeasesLost      prometheus.Counter
	// LISTEN/NOTIFY wakeups: 1 while the listener connection is up.
	ListenerConnected  prometheus.Gauge
	ListenerReconnects prometheus.Counter
}

// New creates the metrics and registers them, plus the standard Go runtime and
// process collectors, on reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		EventsEnqueued: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookshot_events_enqueued_total",
			Help: "Events accepted by the API (duplicates by idempotency key excluded).",
		}),
		Attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookshot_attempts_total",
			Help: "HTTP delivery attempts by outcome.",
		}, []string{"outcome"}),
		AttemptDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "hookshot_attempt_duration_seconds",
			Help:    "Duration of a single delivery attempt.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}, []string{"outcome"}),
		Deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookshot_deliveries_total",
			Help: "Deliveries that reached a final state.",
		}, []string{"result"}),
		Retries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookshot_retries_scheduled_total",
			Help: "Failed attempts that were scheduled for another try.",
		}),
		DeliveryLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "hookshot_delivery_latency_seconds",
			Help:    "Time from enqueue to successful delivery, including retries.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300},
		}),
		QueueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "hookshot_queue_depth",
			Help: "Deliveries not yet succeeded, by status.",
		}, []string{"status"}),
		LeasesReclaimed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookshot_leases_reclaimed_total",
			Help: "In-flight deliveries whose lease expired and were returned to the queue.",
		}),
		CircuitOpened: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookshot_circuit_opened_total",
			Help: "Times an endpoint's circuit breaker opened.",
		}),
		LeasesLost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookshot_leases_lost_total",
			Help: "Attempts whose result was discarded because the lease had expired.",
		}),
		ListenerConnected: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "hookshot_listener_connected",
			Help: "1 while the LISTEN connection for worker wakeups is up; 0 means workers are polling.",
		}),
		ListenerReconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookshot_listener_reconnects_total",
			Help: "Times the LISTEN connection was lost after being established.",
		}),
	}
	reg.MustRegister(
		m.EventsEnqueued, m.Attempts, m.AttemptDuration, m.Deliveries, m.Retries,
		m.DeliveryLatency, m.QueueDepth, m.LeasesReclaimed, m.CircuitOpened, m.LeasesLost,
		m.ListenerConnected, m.ListenerReconnects,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}
