package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Database size, table count per database, cache hit rate and commit rate.
 */

const (
	databaseSizeSql = `SELECT sodddatname, sodddatsize FROM gp_toolkit.gp_size_of_database`
	tableCountSql   = `SELECT count(*) FROM information_schema.tables
	                   WHERE table_schema NOT IN ('gp_toolkit', 'information_schema', 'pg_catalog')`
	hitCacheRateSql = `SELECT COALESCE(sum(blks_hit) / NULLIF(sum(blks_read) + sum(blks_hit), 0) * 100, 100) FROM pg_stat_database`
	txCommitRateSql = `SELECT COALESCE(sum(xact_commit) / NULLIF(sum(xact_commit) + sum(xact_rollback), 0) * 100, 100) FROM pg_stat_database`
)

var (
	databaseSizeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "database_name_mb_size"),
		"Size of each database in MB (gp_toolkit.gp_size_of_database)",
		[]string{"dbname"}, nil,
	)

	databaseSizeBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "database_size_bytes"),
		"Size of each database in bytes (gp_toolkit.gp_size_of_database, WEM whpg.db.size)",
		[]string{"dbname"}, nil,
	)

	tablesCountDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "database_table_total_count"),
		"Number of tables and views of each database (user schemas)",
		[]string{"dbname"}, nil,
	)

	hitCacheRateDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "database_hit_cache_percent_rate"),
		"Buffer cache hit percent of all databases",
		nil, nil,
	)

	txCommitRateDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "database_transition_commit_percent_rate"),
		"Transaction commit percent of all databases",
		nil, nil,
	)
)

func NewDatabaseSizeScraper() Scraper {
	return databaseSizeScraper{}
}

type databaseSizeScraper struct{}

func (databaseSizeScraper) Name() string { return "database_size" }

func (databaseSizeScraper) Help() string {
	return "database size, table count per database (connects to each database), cache hit and commit rate"
}

func (databaseSizeScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	names := make([]string, 0)
	errs := make([]error, 0)

	err := queryEach(ctx, db, databaseSizeSql, func(rows *sql.Rows) error {
		var dbname string
		var size float64
		if err := rows.Scan(&dbname, &size); err != nil {
			return err
		}

		ch <- prometheus.MustNewConstMetric(databaseSizeDesc, prometheus.GaugeValue, size/(1024*1024), dbname)
		ch <- prometheus.MustNewConstMetric(databaseSizeBytesDesc, prometheus.GaugeValue, size, dbname)
		names = append(names, dbname)
		return nil
	})
	if err != nil {
		errs = append(errs, err)
	}

	for _, dbname := range names {
		if databaseExcluded(dbname) {
			continue
		}
		err := withDatabase(ctx, dbname, func(conn *sql.DB) error {
			var count float64
			if err := conn.QueryRowContext(ctx, tableCountSql).Scan(&count); err != nil {
				return err
			}
			ch <- prometheus.MustNewConstMetric(tablesCountDesc, prometheus.GaugeValue, count, dbname)
			return nil
		})
		if err != nil {
			errs = append(errs, err)
		}
	}

	var hitRate, commitRate float64
	if err := queryOne(ctx, db, hitCacheRateSql, &hitRate); err != nil {
		errs = append(errs, err)
	} else {
		ch <- prometheus.MustNewConstMetric(hitCacheRateDesc, prometheus.GaugeValue, hitRate)
	}
	if err := queryOne(ctx, db, txCommitRateSql, &commitRate); err != nil {
		errs = append(errs, err)
	} else {
		ch <- prometheus.MustNewConstMetric(txCommitRateDesc, prometheus.GaugeValue, commitRate)
	}

	return combineErr(errs...)
}
