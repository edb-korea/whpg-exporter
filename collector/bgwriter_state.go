package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

// Background writer / checkpointer statistics of the coordinator (pg_stat_bgwriter).
const (
	statBgwriterSql_V6 = ` SELECT checkpoints_timed, checkpoints_req, checkpoint_write_time, checkpoint_sync_time, buffers_checkpoint
			 , buffers_clean, maxwritten_clean, buffers_backend, buffers_backend_fsync, buffers_alloc, stats_reset FROM pg_stat_bgwriter`
	statBgwriterSql_V5 = ` SELECT checkpoints_timed, checkpoints_req, 0 as checkpoint_write_time, 0 as checkpoint_sync_time, buffers_checkpoint
			 , buffers_clean, maxwritten_clean, buffers_backend, 0 as buffers_backend_fsync, buffers_alloc, NULL::timestamp as stats_reset FROM pg_stat_bgwriter`
)

var (
	checkpointsTimedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_checkpoints_timed_total"),
		"Number of scheduled checkpoints that have been performed",
		nil,
		nil,
	)

	checkpointsReqDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_checkpoints_req_total"),
		"Number of requested checkpoints that have been performed",
		nil,
		nil,
	)

	checkpointWriteTimeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_checkpoint_write_time_seconds_total"),
		"Total amount of time that has been spent in the portion of checkpoint processing where files are written to disk",
		nil,
		nil,
	)

	checkpointSyncTimeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_checkpoint_sync_time_seconds_total"),
		"Total amount of time that has been spent in the portion of checkpoint processing where files are synchronized to disk",
		nil,
		nil,
	)

	buffersCheckpointDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_buffers_checkpoint_total"),
		"Number of buffers written during checkpoints",
		nil,
		nil,
	)

	buffersCleanDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_buffers_clean_total"),
		"Number of buffers written by the background writer",
		nil,
		nil,
	)

	maxWrittenCleanDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_maxwritten_clean_total"),
		"Number of times the background writer stopped a cleaning scan because it had written too many buffers",
		nil,
		nil,
	)

	buffersBackendDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_buffers_backend_total"),
		"Number of buffers written directly by a backend",
		nil,
		nil,
	)

	buffersBackendFsyncDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_buffers_backend_fsync_total"),
		"Number of times a backend had to execute its own fsync call",
		nil,
		nil,
	)

	buffersAllocDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_buffers_alloc_total"),
		"Number of buffers allocated",
		nil,
		nil,
	)

	statsResetDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "bgwriter_stats_reset_timestamp"),
		"Time at which these statistics were last reset",
		nil,
		nil,
	)
)

func NewBgWriterStateScraper() Scraper {
	return &bgWriterStateScraper{}
}

type bgWriterStateScraper struct{}

func (bgWriterStateScraper) Name() string { return "bgwriter" }

func (bgWriterStateScraper) Help() string {
	return "pg_stat_bgwriter checkpoint/buffer statistics of the coordinator"
}

func (bgWriterStateScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	querySql := statBgwriterSql_V6
	if ver < 6 {
		querySql = statBgwriterSql_V5
	}

	var checkpointsTimed, checkpointsReq, buffersCheckpoint, buffersClean, maxWrittenClean,
		buffersBackend, buffersBackendFsync, buffersAlloc float64
	var checkpointWriteTime, checkpointSyncTime float64
	var statsReset sql.NullTime

	if err := queryOne(ctx, db, querySql, &checkpointsTimed, &checkpointsReq, &checkpointWriteTime, &checkpointSyncTime,
		&buffersCheckpoint, &buffersClean, &maxWrittenClean, &buffersBackend, &buffersBackendFsync, &buffersAlloc,
		&statsReset); err != nil {
		return err
	}

	ch <- prometheus.MustNewConstMetric(checkpointsTimedDesc, prometheus.CounterValue, checkpointsTimed)
	ch <- prometheus.MustNewConstMetric(checkpointsReqDesc, prometheus.CounterValue, checkpointsReq)
	ch <- prometheus.MustNewConstMetric(checkpointWriteTimeDesc, prometheus.CounterValue, checkpointWriteTime/1000)
	ch <- prometheus.MustNewConstMetric(checkpointSyncTimeDesc, prometheus.CounterValue, checkpointSyncTime/1000)
	ch <- prometheus.MustNewConstMetric(buffersCheckpointDesc, prometheus.CounterValue, buffersCheckpoint)
	ch <- prometheus.MustNewConstMetric(buffersCleanDesc, prometheus.CounterValue, buffersClean)
	ch <- prometheus.MustNewConstMetric(maxWrittenCleanDesc, prometheus.CounterValue, maxWrittenClean)
	ch <- prometheus.MustNewConstMetric(buffersBackendDesc, prometheus.CounterValue, buffersBackend)
	ch <- prometheus.MustNewConstMetric(buffersBackendFsyncDesc, prometheus.CounterValue, buffersBackendFsync)
	ch <- prometheus.MustNewConstMetric(buffersAllocDesc, prometheus.CounterValue, buffersAlloc)
	if statsReset.Valid {
		ch <- prometheus.MustNewConstMetric(statsResetDesc, prometheus.GaugeValue, float64(statsReset.Time.UTC().Unix()))
	}

	return nil
}
