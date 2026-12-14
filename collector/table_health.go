package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Table health scraper (connects to every database).
 *
 * 7.x : bloat from the dead tuple ratio of pg_stat_all_tables, which is
 *       cluster aware on WHPG 7 for heap, AO and AOCO tables (same method as WEM).
 *       Number of tables without statistics (never analyzed).
 * 6.x : gp_toolkit.gp_bloat_diag (heap tables), reported as the upstream metric
 *       greenplum_server_database_table_bloat_list.
 */

const (
	userSchemaFilter = `schemaname NOT IN ('pg_catalog', 'information_schema', 'gp_toolkit', 'pg_toast', 'pg_aoseg', 'pg_bitmapindex')
	                    AND schemaname NOT LIKE 'pg_temp%' AND schemaname NOT LIKE 'pg_toast_temp%'`

	deadTupleSql_V7 = `
		SELECT schemaname, relname, n_live_tup::float8, n_dead_tup::float8,
		       (n_dead_tup::float8 / NULLIF(n_live_tup + n_dead_tup, 0) * 100)::float8 AS dead_pct
		FROM pg_stat_all_tables
		WHERE ` + userSchemaFilter + `
		  AND n_dead_tup > 0
		  AND (n_dead_tup::float8 / NULLIF(n_live_tup + n_dead_tup, 0) * 100) >= $1
		ORDER BY n_dead_tup DESC
		LIMIT $2`

	tableStatsSummarySql_V7 = `
		SELECT count(*)::float8,
		       count(*) FILTER (WHERE last_analyze IS NULL AND last_autoanalyze IS NULL)::float8,
		       COALESCE(sum(n_dead_tup), 0)::float8
		FROM pg_stat_all_tables
		WHERE ` + userSchemaFilter

	bloatTableSql_V6 = `
		SELECT bdinspname, bdirelname, bdirelpages::text, bdiexppages::text,
		       (CASE WHEN position('significant' in bdidiag) > 0 THEN 2
		             WHEN position('moderate' in bdidiag) > 0 THEN 1
		             ELSE 0 END)::float8 AS bloat_state
		FROM gp_toolkit.gp_bloat_diag
		ORDER BY bloat_state DESC, bdirelpages DESC
		LIMIT $1`
)

var tableLabels = []string{"dbname", "schema", "table"}

var (
	tableDeadRatioDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemTable, "dead_tuple_ratio_percent"),
		"Dead tuple ratio of the table in percent (top N tables above the threshold per database)",
		tableLabels, nil,
	)

	tableDeadTuplesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemTable, "dead_tuples"),
		"Number of dead tuples of the table (top N tables above the threshold per database)",
		tableLabels, nil,
	)

	tableLiveTuplesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemTable, "live_tuples"),
		"Number of live tuples of the table (top N tables above the threshold per database)",
		tableLabels, nil,
	)

	dbTablesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemDatabase, "user_tables"),
		"Number of user tables in pg_stat_all_tables of the database",
		[]string{"dbname"}, nil,
	)

	dbTablesNoStatsDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemDatabase, "tables_without_statistics"),
		"Number of user tables that have never been analyzed",
		[]string{"dbname"}, nil,
	)

	dbDeadTuplesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemDatabase, "dead_tuples"),
		"Total number of dead tuples of the user tables of the database",
		[]string{"dbname"}, nil,
	)

	bloatTableDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "database_table_bloat_list"),
		"Bloated tables from gp_toolkit.gp_bloat_diag (1 = moderate, 2 = significant), GP6 only",
		[]string{"dbname", "schema", "table", "relpages", "exppages"}, nil,
	)
)

func NewTableHealthScraper() Scraper {
	return tableHealthScraper{}
}

type tableHealthScraper struct{}

func (tableHealthScraper) Name() string { return "table_health" }

func (tableHealthScraper) Help() string {
	return "table bloat (dead tuples) and tables without statistics, per database (connects to each database)"
}

func (tableHealthScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	names, err := listDatabases(ctx, db)
	if err != nil {
		return err
	}

	errs := make([]error, 0)
	for _, dbname := range names {
		err := withDatabase(ctx, dbname, func(conn *sql.DB) error {
			if ver >= 7 {
				return scrapeTableHealthV7(ctx, conn, ch, dbname)
			}
			return scrapeTableBloatV6(ctx, conn, ch, dbname)
		})
		if err != nil {
			errs = append(errs, err)
		}
	}
	return combineErr(errs...)
}

func scrapeTableHealthV7(ctx context.Context, conn *sql.DB, ch chan<- prometheus.Metric, dbname string) error {
	errT := queryEach(ctx, conn, deadTupleSql_V7, func(rows *sql.Rows) error {
		var schema, table string
		var live, dead, pct float64
		if err := rows.Scan(&schema, &table, &live, &dead, &pct); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(tableDeadRatioDesc, prometheus.GaugeValue, pct, dbname, schema, table)
		ch <- prometheus.MustNewConstMetric(tableDeadTuplesDesc, prometheus.GaugeValue, dead, dbname, schema, table)
		ch <- prometheus.MustNewConstMetric(tableLiveTuplesDesc, prometheus.GaugeValue, live, dbname, schema, table)
		return nil
	}, options.TableHealthMinDeadRatio, options.TableHealthLimit)

	var total, noStats, deadTotal float64
	errS := conn.QueryRowContext(ctx, tableStatsSummarySql_V7).Scan(&total, &noStats, &deadTotal)
	if errS == nil {
		ch <- prometheus.MustNewConstMetric(dbTablesDesc, prometheus.GaugeValue, total, dbname)
		ch <- prometheus.MustNewConstMetric(dbTablesNoStatsDesc, prometheus.GaugeValue, noStats, dbname)
		ch <- prometheus.MustNewConstMetric(dbDeadTuplesDesc, prometheus.GaugeValue, deadTotal, dbname)
	}

	return combineErr(errT, errS)
}

func scrapeTableBloatV6(ctx context.Context, conn *sql.DB, ch chan<- prometheus.Metric, dbname string) error {
	return queryEach(ctx, conn, bloatTableSql_V6, func(rows *sql.Rows) error {
		var schema, table, relpages, exppages string
		var state float64
		if err := rows.Scan(&schema, &table, &relpages, &exppages, &state); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(bloatTableDesc, prometheus.GaugeValue, state, dbname, schema, table, relpages, exppages)
		return nil
	}, options.TableHealthLimit)
}
