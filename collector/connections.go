package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Connection count scraper.
 *
 * WHPG/GP7 (PostgreSQL 12) removed pg_stat_activity.waiting; a session is
 * regarded as waiting when it is active and waits on a lock or on the
 * resource manager (same rule as WarehousePG Enterprise Manager). Only client
 * backends are counted on 7.x so that background processes are not reported
 * as connections.
 */

const (
	waitEventTypesV7 = `('Lock', 'LWLock', 'BufferPin', 'ResourceGroup', 'ResourceQueue')`

	connectionsSql_V7 = `SELECT
		  count(*) total,
		  count(*) FILTER (WHERE state <> 'active') idle,
		  count(*) FILTER (WHERE state = 'active') active,
		  count(*) FILTER (WHERE state = 'active' AND COALESCE(wait_event_type, '') NOT IN ` + waitEventTypesV7 + `) running,
		  count(*) FILTER (WHERE state = 'active' AND wait_event_type IN ` + waitEventTypesV7 + `) waiting
		FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'`
	connectionsSql_V6 = `SELECT
		  count(*) total,
		  count(*) FILTER (WHERE state <> 'active') idle,
		  count(*) FILTER (WHERE state = 'active') active,
		  count(*) FILTER (WHERE state = 'active' AND NOT waiting) running,
		  count(*) FILTER (WHERE state = 'active' AND waiting) waiting
		FROM pg_stat_activity WHERE pid <> pg_backend_pid()`
	connectionsSql_V5 = `SELECT
		  count(*) total,
		  sum(CASE WHEN current_query = '<IDLE>' THEN 1 ELSE 0 END) idle,
		  sum(CASE WHEN current_query <> '<IDLE>' THEN 1 ELSE 0 END) active,
		  sum(CASE WHEN current_query <> '<IDLE>' AND NOT waiting THEN 1 ELSE 0 END) running,
		  sum(CASE WHEN current_query <> '<IDLE>' AND waiting THEN 1 ELSE 0 END) waiting
		FROM pg_stat_activity WHERE procpid <> pg_backend_pid()`
)

var (
	currentConnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "total_connections"),
		"Current connections of the cluster at scrape time",
		nil, nil,
	)

	idleConnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "idle_connections"),
		"Idle connections of the cluster at scrape time",
		nil, nil,
	)

	activeConnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "active_connections"),
		"Active connections of the cluster at scrape time",
		nil, nil,
	)

	runningConnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "running_connections"),
		"Active connections that are not waiting at scrape time",
		nil, nil,
	)

	queuingConnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "waiting_connections"),
		"Active connections waiting on a lock or the resource manager at scrape time",
		nil, nil,
	)
)

func NewConnectionsScraper() Scraper {
	return &connectionsScraper{}
}

type connectionsScraper struct{}

func (connectionsScraper) Name() string { return "connections" }

func (connectionsScraper) Help() string { return "total/idle/active/running/waiting connections" }

func (connectionsScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	querySql := connectionsSql_V7
	switch {
	case ver < 6:
		querySql = connectionsSql_V5
	case ver < 7:
		querySql = connectionsSql_V6
	}

	var total, idle, active, running, waiting sql.NullFloat64
	if err := queryOne(ctx, db, querySql, &total, &idle, &active, &running, &waiting); err != nil {
		return err
	}

	ch <- prometheus.MustNewConstMetric(currentConnDesc, prometheus.GaugeValue, total.Float64)
	ch <- prometheus.MustNewConstMetric(idleConnDesc, prometheus.GaugeValue, idle.Float64)
	ch <- prometheus.MustNewConstMetric(activeConnDesc, prometheus.GaugeValue, active.Float64)
	ch <- prometheus.MustNewConstMetric(runningConnDesc, prometheus.GaugeValue, running.Float64)
	ch <- prometheus.MustNewConstMetric(queuingConnDesc, prometheus.GaugeValue, waiting.Float64)

	return nil
}
