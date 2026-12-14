package collector

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Replication scraper: WAL replication between every primary and its mirror
 * and between the coordinator and the standby (gp_stat_replication, also used
 * by WEM).
 */

const (
	replicationSql_V7 = `
		SELECT r.gp_segment_id,
		       COALESCE(p.hostname, ''), COALESCE(m.hostname, ''),
		       COALESCE(r.state, ''), COALESCE(r.sync_state, ''), COALESCE(r.sync_error, ''),
		       COALESCE(pg_wal_lsn_diff(r.sent_lsn, r.replay_lsn), 0)::float8,
		       COALESCE(pg_wal_lsn_diff(r.sent_lsn, r.flush_lsn), 0)::float8,
		       COALESCE(EXTRACT(EPOCH FROM r.write_lag), 0)::float8,
		       COALESCE(EXTRACT(EPOCH FROM r.flush_lag), 0)::float8,
		       COALESCE(EXTRACT(EPOCH FROM r.replay_lag), 0)::float8
		FROM gp_stat_replication r
		LEFT JOIN gp_segment_configuration p ON p.content = r.gp_segment_id AND p.role = 'p'
		LEFT JOIN gp_segment_configuration m ON m.content = r.gp_segment_id AND m.role = 'm'`
	replicationSql_V6 = `
		SELECT r.gp_segment_id,
		       COALESCE(p.hostname, ''), COALESCE(m.hostname, ''),
		       COALESCE(r.state, ''), COALESCE(r.sync_state, ''), COALESCE(r.sync_error, ''),
		       COALESCE(pg_xlog_location_diff(r.sent_location, r.replay_location), 0)::float8,
		       COALESCE(pg_xlog_location_diff(r.sent_location, r.flush_location), 0)::float8,
		       0::float8, 0::float8, 0::float8
		FROM gp_stat_replication r
		LEFT JOIN gp_segment_configuration p ON p.content = r.gp_segment_id AND p.role = 'p'
		LEFT JOIN gp_segment_configuration m ON m.content = r.gp_segment_id AND m.role = 'm'`
)

var replLabels = []string{"content", "primary_host", "mirror_host"}

var (
	replStateDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "state"),
		"WAL sender state of each primary (content -1 = coordinator -> standby). Always 1",
		[]string{"content", "primary_host", "mirror_host", "state", "sync_state", "sync_error"}, nil,
	)

	replStreamingDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "streaming"),
		"1 if the WAL sender is streaming and in sync without error, otherwise 0",
		replLabels, nil,
	)

	replReplayLagBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "replay_lag_bytes"),
		"WAL bytes sent but not yet replayed on the mirror/standby",
		replLabels, nil,
	)

	replFlushLagBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "flush_lag_bytes"),
		"WAL bytes sent but not yet flushed on the mirror/standby",
		replLabels, nil,
	)

	replWriteLagDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "write_lag_seconds"),
		"write_lag of the WAL sender (7.x only)",
		replLabels, nil,
	)

	replFlushLagDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "flush_lag_seconds"),
		"flush_lag of the WAL sender (7.x only)",
		replLabels, nil,
	)

	replReplayLagDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemRepl, "replay_lag_seconds"),
		"replay_lag of the WAL sender (7.x only)",
		replLabels, nil,
	)
)

func NewReplicationScraper() Scraper {
	return replicationScraper{}
}

type replicationScraper struct{}

func (replicationScraper) Name() string { return "replication" }

func (replicationScraper) Help() string {
	return "primary->mirror and coordinator->standby WAL replication state and lag"
}

func (replicationScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	querySql := replicationSql_V7
	if ver < 7 {
		querySql = replicationSql_V6
	}

	return queryEach(ctx, db, querySql, func(rows *sql.Rows) error {
		var content int
		var primaryHost, mirrorHost, state, syncState, syncError string
		var replayLagBytes, flushLagBytes, writeLag, flushLag, replayLag float64

		if err := rows.Scan(&content, &primaryHost, &mirrorHost, &state, &syncState, &syncError,
			&replayLagBytes, &flushLagBytes, &writeLag, &flushLag, &replayLag); err != nil {
			return err
		}

		c := strconv.Itoa(content)
		streaming := state == "streaming" && syncState == "sync" && (syncError == "" || syncError == "none")

		ch <- prometheus.MustNewConstMetric(replStateDesc, prometheus.GaugeValue, 1, c, primaryHost, mirrorHost, state, syncState, syncError)
		ch <- prometheus.MustNewConstMetric(replStreamingDesc, prometheus.GaugeValue, boolToFloat(streaming), c, primaryHost, mirrorHost)
		ch <- prometheus.MustNewConstMetric(replReplayLagBytesDesc, prometheus.GaugeValue, replayLagBytes, c, primaryHost, mirrorHost)
		ch <- prometheus.MustNewConstMetric(replFlushLagBytesDesc, prometheus.GaugeValue, flushLagBytes, c, primaryHost, mirrorHost)
		if ver >= 7 {
			ch <- prometheus.MustNewConstMetric(replWriteLagDesc, prometheus.GaugeValue, writeLag, c, primaryHost, mirrorHost)
			ch <- prometheus.MustNewConstMetric(replFlushLagDesc, prometheus.GaugeValue, flushLag, c, primaryHost, mirrorHost)
			ch <- prometheus.MustNewConstMetric(replReplayLagDesc, prometheus.GaugeValue, replayLag, c, primaryHost, mirrorHost)
		}
		return nil
	})
}
