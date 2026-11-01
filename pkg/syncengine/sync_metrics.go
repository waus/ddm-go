package syncengine

import (
	"context"
	"errors"

	"github.com/waus/ddm-go/pkg/proto"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	syncSourceCountMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_sync_sources",
		Help: "Number of registered synchronization sources.",
	})
	syncSourceRatingMetric = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ddm_sync_source_rating",
		Help: "Current internal rating assigned to a synchronization source.",
	}, []string{"source"})
	syncSourceDispatchMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_sync_source_dispatch_total",
		Help: "Number of synchronization dispatch attempts per source.",
	}, []string{"source", "result"})
	syncSourceOperationDurationMetric = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ddm_sync_source_operation_duration_seconds",
		Help:    "Duration of synchronization source operations.",
		Buckets: prometheus.DefBuckets,
	}, []string{"source", "operation", "result"})
	syncSourceBlobsMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_sync_source_blobs_total",
		Help: "Number of sync blobs received and processed from a source.",
	}, []string{"source", "result"})
	syncSourceNodesMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_sync_source_nodes_total",
		Help: "Number of tree nodes processed while synchronizing from a source.",
	}, []string{"source", "node_type", "result"})

	syncWorkerTaskDurationMetric = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ddm_sync_worker_task_duration_seconds",
		Help:    "Duration of synchronization tasks executed by workers.",
		Buckets: prometheus.DefBuckets,
	}, []string{"source", "result"})
)

func syncMetricResult(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "canceled"
	case errors.Is(err, proto.ErrSyncSourceUnavailable):
		return "unavailable"
	case errors.Is(err, proto.ErrSyncSourceRequestFailed):
		return "request_failed"
	case errors.Is(err, proto.ErrSyncSourceInvalidResponse):
		return "invalid_response"
	default:
		return "error"
	}
}
