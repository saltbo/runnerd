// Package metrics exposes what the fleet does as Prometheus metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/saltbo/runnerd/internal/fleet"
)

// Metrics records the fleet's work. It implements fleet.Recorder.
type Metrics struct {
	assigned  *prometheus.CounterVec
	launched  prometheus.Counter
	retired   *prometheus.CounterVec
	slots     *prometheus.GaugeVec
	jobWait   prometheus.Histogram
	reconcile *prometheus.CounterVec
	events    *prometheus.CounterVec
	failed    *prometheus.CounterVec
}

// New registers the metrics with reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		assigned: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "runnerd_assignments_total", Help: "Runners handed to a repository, by whether the slot was already running.",
		}, []string{"slot"}),
		launched: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "runnerd_launches_total", Help: "Slots dispatched.",
		}),
		retired: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "runnerd_retirements_total", Help: "Slots stopped before taking a job, by reason.",
		}, []string{"reason"}),
		slots: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "runnerd_slots", Help: "Slots by state after the last reconcile.",
		}, []string{"state"}),
		jobWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "runnerd_job_wait_seconds",
			Help:    "Time from a served job being queued to a runner starting it.",
			Buckets: []float64{1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 300, 600},
		}),
		reconcile: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "runnerd_reconciles_total", Help: "Reconcile passes by result.",
		}, []string{"result"}),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "runnerd_webhook_jobs_total", Help: "Workflow job events received, by status.",
		}, []string{"status"}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "runnerd_slot_failures_total", Help: "Slot allocations that failed, by the task that failed.",
		}, []string{"task"}),
	}
	reg.MustRegister(m.assigned, m.launched, m.retired, m.slots, m.jobWait, m.reconcile, m.events, m.failed)
	return m
}

func (m *Metrics) Assigned(_ fleet.Repo, warm bool) {
	if warm {
		m.assigned.WithLabelValues("running").Inc()
	} else {
		m.assigned.WithLabelValues("pending").Inc()
	}
}

func (m *Metrics) Launched() { m.launched.Inc() }

func (m *Metrics) Retired(reason string) { m.retired.WithLabelValues(reason).Inc() }

func (m *Metrics) Slots(warmRunning, warmPending, assigned, busy int) {
	m.slots.WithLabelValues("warm_running").Set(float64(warmRunning))
	m.slots.WithLabelValues("warm_pending").Set(float64(warmPending))
	m.slots.WithLabelValues("assigned").Set(float64(assigned))
	m.slots.WithLabelValues("busy").Set(float64(busy))
}

// Reconciled counts one reconcile pass.
func (m *Metrics) Reconciled(err error) {
	if err != nil {
		m.reconcile.WithLabelValues("error").Inc()
		return
	}
	m.reconcile.WithLabelValues("ok").Inc()
}

// Event counts a webhook job event and, when a runner started a served job,
// how long it waited.
func (m *Metrics) Event(j fleet.Job, served bool) {
	m.events.WithLabelValues(string(j.Status)).Inc()
	if served && j.Status == fleet.JobInProgress && !j.StartedAt.IsZero() && !j.CreatedAt.IsZero() {
		m.jobWait.Observe(j.StartedAt.Sub(j.CreatedAt).Seconds())
	}
}

// SlotFailed counts a failed slot allocation.
func (m *Metrics) SlotFailed(task string) { m.failed.WithLabelValues(task).Inc() }
