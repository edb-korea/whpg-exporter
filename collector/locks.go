package collector

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Lock scraper.
 *
 *  - greenplum_server_locks_table_detail : one series per locking session
 *    (value = start time of the transaction/query). The query text is a label,
 *    truncated to --collector.locks.query-length characters.
 *  - greenplum_server_locks_count        : number of locks by mode and granted.
 */

const (
	locksQuerySql_V6 = `
		SELECT pg_locks.pid
		     , pg_database.datname
		     , COALESCE(pg_stat_activity.usename, '')
		     , locktype
		     , mode
		     , COALESCE(pg_stat_activity.application_name, '')
		     , COALESCE(state, '')
		     , CASE WHEN granted THEN 'get_lock' ELSE 'wait_lock' END lock_satus
		     , COALESCE(pg_stat_activity.query, '')
		     , least(query_start, xact_start) start_time
		     , count(*)::float
		  FROM pg_locks
		  JOIN pg_database ON pg_locks.database = pg_database.oid
		  JOIN pg_stat_activity ON pg_locks.pid = pg_stat_activity.pid
		 WHERE NOT pg_locks.pid = pg_backend_pid()
		   AND COALESCE(pg_stat_activity.application_name, '') <> 'pg_statsinfod'
		 GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
		 ORDER BY start_time`
	locksQuerySql_V5 = `
		SELECT pg_locks.pid
		     , pg_database.datname
		     , COALESCE(pg_stat_activity.usename, '')
		     , locktype
		     , mode
		     , COALESCE(pg_stat_activity.application_name, '')
		     , 'unknown' AS state
		     , CASE WHEN granted THEN 'get_lock' ELSE 'wait_lock' END lock_satus
		     , COALESCE(pg_stat_activity.current_query, '')
		     , least(query_start, xact_start) start_time
		     , count(*)::float
		  FROM pg_locks
		  JOIN pg_database ON pg_locks.database = pg_database.oid
		  JOIN pg_stat_activity ON pg_locks.pid = pg_stat_activity.procpid
		 WHERE NOT pg_locks.pid = pg_backend_pid()
		   AND COALESCE(pg_stat_activity.application_name, '') <> 'pg_statsinfod'
		 GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
		 ORDER BY start_time`

	locksCountSql = `SELECT mode, granted, count(*) FROM pg_locks WHERE pid <> pg_backend_pid() GROUP BY 1, 2`
)

var (
	locksDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "locks_table_detail"),
		"Locks held or awaited by each session (value = unix time the transaction/query started)",
		[]string{"pid", "datname", "usename", "locktype", "mode", "application_name", "state", "lock_satus", "query"},
		nil,
	)

	locksCountDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "locks_count"),
		"Number of locks on the coordinator by lock mode and whether the lock is granted",
		[]string{"mode", "granted"},
		nil,
	)
)

func NewLocksScraper() Scraper {
	return &locksScraper{}
}

type locksScraper struct{}

func (locksScraper) Name() string { return "locks" }

func (locksScraper) Help() string { return "lock details per session and lock counts" }

func (locksScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	querySql := locksQuerySql_V6
	if ver < 6 {
		querySql = locksQuerySql_V5
	}

	errD := queryEach(ctx, db, querySql, func(rows *sql.Rows) error {
		var pid, datname, usename, locktype, mode, applicationName, state, lockStatus, query string
		var startTime sql.NullTime
		var count float64

		if err := rows.Scan(&pid, &datname, &usename, &locktype, &mode, &applicationName, &state, &lockStatus,
			&query, &startTime, &count); err != nil {
			return err
		}

		var ts float64
		if startTime.Valid {
			ts = float64(startTime.Time.UTC().Unix())
		}

		ch <- prometheus.MustNewConstMetric(locksDesc, prometheus.GaugeValue, ts, pid, datname, usename, locktype, mode,
			applicationName, state, lockStatus, truncate(query, options.LockQueryLength))
		return nil
	})

	errC := queryEach(ctx, db, locksCountSql, func(rows *sql.Rows) error {
		var mode string
		var granted bool
		var count float64
		if err := rows.Scan(&mode, &granted, &count); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(locksCountDesc, prometheus.GaugeValue, count, mode, strconv.FormatBool(granted))
		return nil
	})

	return combineErr(errD, errC)
}

// truncate shortens s to at most n runes (n <= 0 disables truncation).
func truncate(s string, n int) string {
	if n <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}
