package collector

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Query activity scraper (WEM: user_queries_state_count.sql, query_duration.sql)
 *
 *  - sessions by state (active / idle / idle in transaction / ...)
 *  - blocked (waiting on a lock), waiting (any wait event), long running queries
 *  - active queries waiting per wait_event_type
 *  - longest running active query per database/user
 */

const (
	queryStateSql_V7 = `
		SELECT
		  count(*) FILTER (WHERE state = 'active'),
		  count(*) FILTER (WHERE state = 'idle'),
		  count(*) FILTER (WHERE state = 'idle in transaction'),
		  count(*) FILTER (WHERE state = 'idle in transaction (aborted)'),
		  count(*) FILTER (WHERE state = 'fastpath function call'),
		  count(*) FILTER (WHERE state = 'disabled'),
		  count(*) FILTER (WHERE state = 'active' AND wait_event_type = 'Lock'),
		  count(*) FILTER (WHERE state = 'active' AND wait_event IS NOT NULL),
		  count(*) FILTER (WHERE state = 'active' AND now() - query_start > make_interval(secs => $1)),
		  COALESCE(max(EXTRACT(EPOCH FROM now() - xact_start)) FILTER (WHERE state IN ('idle in transaction', 'idle in transaction (aborted)')), 0)
		FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'`

	queryStateSql_V6 = `
		SELECT
		  count(*) FILTER (WHERE state = 'active'),
		  count(*) FILTER (WHERE state = 'idle'),
		  count(*) FILTER (WHERE state = 'idle in transaction'),
		  count(*) FILTER (WHERE state = 'idle in transaction (aborted)'),
		  count(*) FILTER (WHERE state = 'fastpath function call'),
		  count(*) FILTER (WHERE state = 'disabled'),
		  count(*) FILTER (WHERE state = 'active' AND waiting AND waiting_reason = 'lock'),
		  count(*) FILTER (WHERE state = 'active' AND waiting),
		  count(*) FILTER (WHERE state = 'active' AND now() - query_start > $1 * interval '1 second'),
		  COALESCE(max(EXTRACT(EPOCH FROM now() - xact_start)) FILTER (WHERE state IN ('idle in transaction', 'idle in transaction (aborted)')), 0)
		FROM pg_stat_activity
		WHERE pid <> pg_backend_pid()`

	queryWaitEventSql_V7 = `
		SELECT wait_event_type, count(*) FROM pg_stat_activity
		WHERE state = 'active' AND wait_event_type IS NOT NULL
		  AND pid <> pg_backend_pid() AND backend_type = 'client backend'
		GROUP BY 1`
	queryWaitEventSql_V6 = `
		SELECT COALESCE(waiting_reason, 'unknown'), count(*) FROM pg_stat_activity
		WHERE state = 'active' AND waiting AND pid <> pg_backend_pid()
		GROUP BY 1`

	// WEM: query_duration.sql
	queryMaxDurationSql_V7 = `
		SELECT COALESCE(datname, '_background'), COALESCE(usename, '_background'),
		       COALESCE(max(EXTRACT(EPOCH FROM now() - query_start)), 0)::float
		FROM pg_stat_activity
		WHERE state = 'active' AND pid <> pg_backend_pid() AND backend_type = 'client backend'
		GROUP BY 1, 2`
	queryMaxDurationSql_V6 = `
		SELECT COALESCE(datname, '_background'), COALESCE(usename, '_background'),
		       COALESCE(max(EXTRACT(EPOCH FROM now() - query_start)), 0)::float
		FROM pg_stat_activity
		WHERE state = 'active' AND pid <> pg_backend_pid()
		GROUP BY 1, 2`
)

var (
	sessionsDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "sessions"),
		"Number of client sessions by state (WEM whpg.queries.*)",
		[]string{"state"}, nil,
	)

	queriesBlockedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "queries_blocked"),
		"Number of active queries waiting on a lock (WEM whpg.queries.blocked)",
		nil, nil,
	)

	queriesInWaitDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "queries_in_wait"),
		"Number of active queries waiting on any wait event (WEM whpg.queries.in_wait)",
		nil, nil,
	)

	queriesLongRunningDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "queries_long_running"),
		"Number of active queries running longer than the threshold (WEM whpg.queries.long_running_120s)",
		[]string{"threshold_seconds"}, nil,
	)

	queriesWaitingByTypeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "queries_waiting"),
		"Number of active queries waiting, by wait_event_type (GP6: waiting_reason)",
		[]string{"wait_event_type"}, nil,
	)

	idleInTxMaxDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "idle_in_transaction_max_seconds"),
		"Age of the oldest transaction of a session that is idle in transaction",
		nil, nil,
	)

	queryMaxDurationDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemQuery, "max_duration_seconds"),
		"Duration of the longest running active query per database and user (WEM whpg.query.max_duration_seconds)",
		[]string{"datname", "usename"}, nil,
	)
)

func NewQueryActivityScraper() Scraper {
	return queryActivityScraper{}
}

type queryActivityScraper struct{}

func (queryActivityScraper) Name() string { return "query_activity" }

func (queryActivityScraper) Help() string {
	return "sessions by state, blocked/waiting/long running queries, longest query per db/user"
}

func (queryActivityScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	stateSql, waitSql, durationSql := queryStateSql_V7, queryWaitEventSql_V7, queryMaxDurationSql_V7
	if ver < 7 {
		stateSql, waitSql, durationSql = queryStateSql_V6, queryWaitEventSql_V6, queryMaxDurationSql_V6
	}

	threshold := options.LongRunningQuerySeconds

	var active, idle, idleInTx, idleInTxAborted, fastpath, disabled, blocked, inWait, longRunning, idleInTxMax float64
	errS := db.QueryRowContext(ctx, stateSql, threshold).Scan(&active, &idle, &idleInTx, &idleInTxAborted, &fastpath,
		&disabled, &blocked, &inWait, &longRunning, &idleInTxMax)
	if errS == nil {
		ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, active, "active")
		ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, idle, "idle")
		ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, idleInTx, "idle_in_transaction")
		ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, idleInTxAborted, "idle_in_transaction_aborted")
		ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, fastpath, "fastpath_function_call")
		ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, disabled, "disabled")
		ch <- prometheus.MustNewConstMetric(queriesBlockedDesc, prometheus.GaugeValue, blocked)
		ch <- prometheus.MustNewConstMetric(queriesInWaitDesc, prometheus.GaugeValue, inWait)
		ch <- prometheus.MustNewConstMetric(queriesLongRunningDesc, prometheus.GaugeValue, longRunning, fmt.Sprint(threshold))
		ch <- prometheus.MustNewConstMetric(idleInTxMaxDesc, prometheus.GaugeValue, idleInTxMax)
	}

	errW := queryEach(ctx, db, waitSql, func(rows *sql.Rows) error {
		var waitType string
		var count float64
		if err := rows.Scan(&waitType, &count); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(queriesWaitingByTypeDesc, prometheus.GaugeValue, count, waitType)
		return nil
	})

	errD := queryEach(ctx, db, durationSql, func(rows *sql.Rows) error {
		var datname, usename string
		var seconds float64
		if err := rows.Scan(&datname, &usename, &seconds); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(queryMaxDurationDesc, prometheus.GaugeValue, seconds, datname, usename)
		return nil
	})

	return combineErr(errS, errW, errD)
}
