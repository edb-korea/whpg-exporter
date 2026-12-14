package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Per database statistics of the coordinator (pg_stat_database) and the
 * transaction ID age of every database (max over coordinator and segments,
 * used to watch XID wraparound).
 *
 * WEM: transactions_count.sql (whpg.transactions.total_executed)
 */

const (
	databaseStatsSql = `
		SELECT datname, numbackends, xact_commit, xact_rollback, blks_read, blks_hit,
		       tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted,
		       COALESCE(conflicts, 0), COALESCE(temp_files, 0), COALESCE(temp_bytes, 0), COALESCE(deadlocks, 0)
		  FROM pg_stat_database
		 WHERE datname IS NOT NULL AND datname NOT IN ('template0')`

	databaseXidAgeSql = `
		SELECT datname, max(xid_age)
		  FROM (SELECT datname, age(datfrozenxid) AS xid_age FROM pg_database
		        UNION ALL
		        SELECT datname, age(datfrozenxid) FROM gp_dist_random('pg_database')) t
		 GROUP BY datname`
)

var dbStatLabels = []string{"dbname"}

func newDBStatDesc(name, help string) *prometheus.Desc {
	return prometheus.NewDesc(prometheus.BuildFQName(namespace, subSystemDatabase, name), help, dbStatLabels, nil)
}

var (
	dbNumBackendsDesc  = newDBStatDesc("numbackends", "Number of backends connected to the database (coordinator)")
	dbXactCommitDesc   = newDBStatDesc("xact_commit_total", "Number of transactions committed in the database")
	dbXactRollbackDesc = newDBStatDesc("xact_rollback_total", "Number of transactions rolled back in the database")
	dbBlksReadDesc     = newDBStatDesc("blks_read_total", "Number of disk blocks read in the database (coordinator)")
	dbBlksHitDesc      = newDBStatDesc("blks_hit_total", "Number of buffer cache hits in the database (coordinator)")
	dbTupReturnedDesc  = newDBStatDesc("tup_returned_total", "Number of rows returned by queries in the database")
	dbTupFetchedDesc   = newDBStatDesc("tup_fetched_total", "Number of rows fetched by queries in the database")
	dbTupInsertedDesc  = newDBStatDesc("tup_inserted_total", "Number of rows inserted by queries in the database")
	dbTupUpdatedDesc   = newDBStatDesc("tup_updated_total", "Number of rows updated by queries in the database")
	dbTupDeletedDesc   = newDBStatDesc("tup_deleted_total", "Number of rows deleted by queries in the database")
	dbConflictsDesc    = newDBStatDesc("conflicts_total", "Number of queries canceled due to conflicts with recovery")
	dbTempFilesDesc    = newDBStatDesc("temp_files_total", "Number of temporary files created by queries (coordinator)")
	dbTempBytesDesc    = newDBStatDesc("temp_bytes_total", "Total amount of data written to temporary files (coordinator)")
	dbDeadlocksDesc    = newDBStatDesc("deadlocks_total", "Number of deadlocks detected in the database")
	dbXidAgeDesc       = newDBStatDesc("xid_age", "Age of datfrozenxid of the database (max over coordinator and segments)")

	transactionsTotalDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "transactions_total"),
		"Total number of committed and rolled back transactions of all databases (WEM whpg.transactions.total_executed)",
		nil, nil,
	)
)

func NewDatabaseStatsScraper() Scraper {
	return databaseStatsScraper{}
}

type databaseStatsScraper struct{}

func (databaseStatsScraper) Name() string { return "database_stats" }

func (databaseStatsScraper) Help() string {
	return "pg_stat_database counters per database, transaction totals and XID age"
}

func (databaseStatsScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	var transactions float64
	errS := queryEach(ctx, db, databaseStatsSql, func(rows *sql.Rows) error {
		var dbname string
		var numBackends, commit, rollback, blksRead, blksHit, tupReturned, tupFetched, tupInserted, tupUpdated,
			tupDeleted, conflicts, tempFiles, tempBytes, deadlocks float64

		if err := rows.Scan(&dbname, &numBackends, &commit, &rollback, &blksRead, &blksHit, &tupReturned, &tupFetched,
			&tupInserted, &tupUpdated, &tupDeleted, &conflicts, &tempFiles, &tempBytes, &deadlocks); err != nil {
			return err
		}

		ch <- prometheus.MustNewConstMetric(dbNumBackendsDesc, prometheus.GaugeValue, numBackends, dbname)
		ch <- prometheus.MustNewConstMetric(dbXactCommitDesc, prometheus.CounterValue, commit, dbname)
		ch <- prometheus.MustNewConstMetric(dbXactRollbackDesc, prometheus.CounterValue, rollback, dbname)
		ch <- prometheus.MustNewConstMetric(dbBlksReadDesc, prometheus.CounterValue, blksRead, dbname)
		ch <- prometheus.MustNewConstMetric(dbBlksHitDesc, prometheus.CounterValue, blksHit, dbname)
		ch <- prometheus.MustNewConstMetric(dbTupReturnedDesc, prometheus.CounterValue, tupReturned, dbname)
		ch <- prometheus.MustNewConstMetric(dbTupFetchedDesc, prometheus.CounterValue, tupFetched, dbname)
		ch <- prometheus.MustNewConstMetric(dbTupInsertedDesc, prometheus.CounterValue, tupInserted, dbname)
		ch <- prometheus.MustNewConstMetric(dbTupUpdatedDesc, prometheus.CounterValue, tupUpdated, dbname)
		ch <- prometheus.MustNewConstMetric(dbTupDeletedDesc, prometheus.CounterValue, tupDeleted, dbname)
		ch <- prometheus.MustNewConstMetric(dbConflictsDesc, prometheus.CounterValue, conflicts, dbname)
		ch <- prometheus.MustNewConstMetric(dbTempFilesDesc, prometheus.CounterValue, tempFiles, dbname)
		ch <- prometheus.MustNewConstMetric(dbTempBytesDesc, prometheus.CounterValue, tempBytes, dbname)
		ch <- prometheus.MustNewConstMetric(dbDeadlocksDesc, prometheus.CounterValue, deadlocks, dbname)
		transactions += commit + rollback
		return nil
	})
	if errS == nil {
		ch <- prometheus.MustNewConstMetric(transactionsTotalDesc, prometheus.CounterValue, transactions)
	}

	errX := queryEach(ctx, db, databaseXidAgeSql, func(rows *sql.Rows) error {
		var dbname string
		var age float64
		if err := rows.Scan(&dbname, &age); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(dbXidAgeDesc, prometheus.GaugeValue, age, dbname)
		return nil
	})

	return combineErr(errS, errX)
}
