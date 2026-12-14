package collector

import (
	"context"
	"database/sql"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Segment scraper: status / role / mode of every segment (from
 * gp_segment_configuration), segment and coordinator counts (the same
 * figures WarehousePG Enterprise Manager shows on its dashboard) and the free
 * disk space of every segment host.
 */

const (
	segmentConfigSql_V6 = `SELECT dbid, content, role, preferred_role, mode, status, port, hostname, address, datadir FROM gp_segment_configuration`
	segmentConfigSql_V5 = `SELECT dbid, content, role, preferred_role, mode, status, port, hostname, address, NULL AS datadir FROM gp_segment_configuration`

	segmentDiskFreeSizeSql = `SELECT trim(dfhostname) AS segment_hostname, min(dfspace)::float8/(1024*1024) AS segment_disk_free_gb
	                          FROM gp_toolkit.gp_disk_free GROUP BY trim(dfhostname)`

	// WEM: segment_counts.sql + coordinator_counts.sql
	segmentCountsSql = `
		SELECT
		  count(*) FILTER (WHERE content >= 0 AND role = 'p' AND status = 'u'),
		  count(*) FILTER (WHERE content >= 0 AND role = 'p' AND status = 'd'),
		  count(*) FILTER (WHERE content >= 0 AND role = 'm' AND status = 'u'),
		  count(*) FILTER (WHERE content >= 0 AND role = 'm' AND status = 'd'),
		  count(*) FILTER (WHERE content >= 0 AND role = 'p' AND mode <> 's'),
		  count(*) FILTER (WHERE content >= 0 AND role = 'm' AND mode <> 's'),
		  count(*) FILTER (WHERE content >= 0 AND role = 'p' AND preferred_role = 'm'),
		  count(*) FILTER (WHERE content = -1 AND role = 'p' AND status = 'u'),
		  count(*) FILTER (WHERE content = -1 AND role = 'p' AND status = 'd'),
		  count(*) FILTER (WHERE content = -1 AND role = 'm' AND status = 'u'),
		  count(*) FILTER (WHERE content = -1 AND role = 'm' AND status = 'd'),
		  count(*) FILTER (WHERE content = -1 AND role = 'm' AND mode <> 's'),
		  count(*) FILTER (WHERE content = -1 AND role = 'p' AND preferred_role = 'm')
		FROM gp_segment_configuration`
)

var segmentLabels = []string{"hostname", "address", "dbid", "content", "preferred_role", "port", "data_dir"}

var (
	statusDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "segment_status"),
		"UP(1) if the segment is running, DOWN(0) if the segment has failed or is unreachable",
		segmentLabels, nil,
	)

	roleDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "segment_role"),
		"The segment's current role: 1 = primary, 2 = mirror",
		segmentLabels, nil,
	)

	modeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "segment_mode"),
		"The replication status of the segment: 1 = synchronized, 2 = resyncing, 3 = change tracking, 4 = not synchronized",
		segmentLabels, nil,
	)

	segmentDiskFreeSizeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "segment_disk_free_gb_size"),
		"Free disk space in GB of the segment data directories on each segment host (minimum of the segments on the host)",
		[]string{"hostname"}, nil,
	)

	segmentCountDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "segment_count"),
		"Number of segments (content >= 0) by current role (primary/mirror) and status (up/down)",
		[]string{"role", "status"}, nil,
	)

	segmentNotInSyncDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "segment_not_in_sync_count"),
		"Number of segments whose mode is not synchronized, by current role",
		[]string{"role"}, nil,
	)

	segmentPromotedMirrorDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "segment_promoted_mirror_count"),
		"Number of mirrors acting as primary (segments not in their preferred role, gprecoverseg -r needed)",
		nil, nil,
	)

	coordinatorCountDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "coordinator_count"),
		"Number of coordinator instances (content = -1) by role (primary/standby) and status (up/down)",
		[]string{"role", "status"}, nil,
	)

	standbyNotInSyncDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "standby_not_in_sync_count"),
		"Number of standby coordinators that are not synchronized",
		nil, nil,
	)

	coordinatorFailedOverDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "coordinator_failed_over"),
		"1 if the coordinator is running on the host configured as standby (failover happened)",
		nil, nil,
	)
)

func NewSegmentScraper() Scraper {
	return segmentScraper{}
}

type segmentScraper struct{}

func (segmentScraper) Name() string { return "segment" }

func (segmentScraper) Help() string {
	return "segment status/role/mode, segment and coordinator counts, segment host free disk"
}

func (segmentScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	errU := scrapeSegmentConfig(ctx, db, ch, ver)
	errN := scrapeSegmentCounts(ctx, db, ch, ver)
	errC := scrapeSegmentDiskFree(ctx, db, ch)

	return combineErr(errU, errN, errC)
}

func scrapeSegmentConfig(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	querySql := segmentConfigSql_V6
	if ver < 6 {
		querySql = segmentConfigSql_V5
	}

	return queryEach(ctx, db, querySql, func(rows *sql.Rows) error {
		var dbID, content, role, preferredRole, mode, status, hostname, address, port string
		var dataDir sql.NullString

		if err := rows.Scan(&dbID, &content, &role, &preferredRole, &mode, &status, &port, &hostname, &address, &dataDir); err != nil {
			return err
		}

		ch <- prometheus.MustNewConstMetric(statusDesc, prometheus.GaugeValue, getStatus(status), hostname, address, dbID, content, preferredRole, port, dataDir.String)
		ch <- prometheus.MustNewConstMetric(roleDesc, prometheus.GaugeValue, getRole(role), hostname, address, dbID, content, preferredRole, port, dataDir.String)
		ch <- prometheus.MustNewConstMetric(modeDesc, prometheus.GaugeValue, getMode(mode), hostname, address, dbID, content, preferredRole, port, dataDir.String)
		return nil
	})
}

func scrapeSegmentCounts(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 { // FILTER clause requires PostgreSQL 9.4
		return nil
	}

	var pUp, pDown, mUp, mDown, pNotSync, mNotSync, promoted,
		cUp, cDown, sUp, sDown, sNotSync, failedOver float64

	if err := queryOne(ctx, db, segmentCountsSql, &pUp, &pDown, &mUp, &mDown, &pNotSync, &mNotSync, &promoted,
		&cUp, &cDown, &sUp, &sDown, &sNotSync, &failedOver); err != nil {
		return err
	}

	ch <- prometheus.MustNewConstMetric(segmentCountDesc, prometheus.GaugeValue, pUp, "primary", "up")
	ch <- prometheus.MustNewConstMetric(segmentCountDesc, prometheus.GaugeValue, pDown, "primary", "down")
	ch <- prometheus.MustNewConstMetric(segmentCountDesc, prometheus.GaugeValue, mUp, "mirror", "up")
	ch <- prometheus.MustNewConstMetric(segmentCountDesc, prometheus.GaugeValue, mDown, "mirror", "down")
	ch <- prometheus.MustNewConstMetric(segmentNotInSyncDesc, prometheus.GaugeValue, pNotSync, "primary")
	ch <- prometheus.MustNewConstMetric(segmentNotInSyncDesc, prometheus.GaugeValue, mNotSync, "mirror")
	ch <- prometheus.MustNewConstMetric(segmentPromotedMirrorDesc, prometheus.GaugeValue, promoted)
	ch <- prometheus.MustNewConstMetric(coordinatorCountDesc, prometheus.GaugeValue, cUp, "primary", "up")
	ch <- prometheus.MustNewConstMetric(coordinatorCountDesc, prometheus.GaugeValue, cDown, "primary", "down")
	ch <- prometheus.MustNewConstMetric(coordinatorCountDesc, prometheus.GaugeValue, sUp, "standby", "up")
	ch <- prometheus.MustNewConstMetric(coordinatorCountDesc, prometheus.GaugeValue, sDown, "standby", "down")
	ch <- prometheus.MustNewConstMetric(standbyNotInSyncDesc, prometheus.GaugeValue, sNotSync)
	ch <- prometheus.MustNewConstMetric(coordinatorFailedOverDesc, prometheus.GaugeValue, failedOver)
	return nil
}

func scrapeSegmentDiskFree(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric) error {
	return queryEach(ctx, db, segmentDiskFreeSizeSql, func(rows *sql.Rows) error {
		var hostName string
		var gbSize float64

		if err := rows.Scan(&hostName, &gbSize); err != nil {
			return err
		}

		ch <- prometheus.MustNewConstMetric(segmentDiskFreeSizeDesc, prometheus.GaugeValue, gbSize, strings.TrimSpace(hostName))
		return nil
	})
}
