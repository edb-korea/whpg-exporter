package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Table skew scraper (connects to every database, expensive).
 *
 * For every table of at least --collector.table_skew.min-size-mb the size on
 * each segment is read with pg_relation_size() through gp_dist_random and the
 * ratio max(size) / avg(size) is reported when it is above 1.5.
 * Upstream query; relstorage does not exist on 7.x so relkind/relam is used there.
 */

const (
	skewTableSql_V7 = `
		SELECT schema_name, table_name, max_div_avg, pg_size_pretty(total_size), total_size::float8
		FROM (
		  SELECT schema_name, table_name,
		         max(size) / (avg(size) + 0.001) AS max_div_avg,
		         sum(size)::bigint AS total_size
		  FROM (SELECT o.gp_segment_id, n.nspname AS schema_name, o.relname AS table_name, pg_relation_size(o.oid) AS size
		        FROM gp_dist_random('pg_class') o
		        JOIN pg_namespace n ON o.relnamespace = n.oid
		        WHERE o.relkind = 'r'
		          AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'gp_toolkit', 'pg_aoseg')) t
		  GROUP BY schema_name, table_name) tab
		WHERE total_size >= $1::bigint * 1024 * 1024 AND max_div_avg > 1.5
		ORDER BY total_size DESC
		LIMIT $2`
	skewTableSql_V6 = `
		SELECT schema_name, table_name, max_div_avg, pg_size_pretty(total_size), total_size::float8
		FROM (
		  SELECT schema_name, table_name,
		         max(size) / (avg(size) + 0.001) AS max_div_avg,
		         sum(size)::bigint AS total_size
		  FROM (SELECT o.gp_segment_id, n.nspname AS schema_name, o.relname AS table_name, pg_relation_size(o.oid) AS size
		        FROM gp_dist_random('pg_class') o
		        JOIN pg_namespace n ON o.relnamespace = n.oid
		        WHERE o.relkind = 'r' AND o.relstorage IN ('a', 'h', 'c')
		          AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'gp_toolkit', 'pg_aoseg')) t
		  GROUP BY schema_name, table_name) tab
		WHERE total_size >= $1::bigint * 1024 * 1024 AND max_div_avg > 1.5
		ORDER BY total_size DESC
		LIMIT $2`
)

var (
	skewTableDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "database_table_skew_list"),
		"Skewed tables: max segment size / avg segment size (only tables above 1.5)",
		[]string{"dbname", "schema", "table", "size"}, nil,
	)

	skewTableBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemTable, "skewed_table_size_bytes"),
		"Total size of the skewed table in bytes (same tables as greenplum_server_database_table_skew_list)",
		tableLabels, nil,
	)
)

func NewTableSkewScraper() Scraper {
	return tableSkewScraper{}
}

type tableSkewScraper struct{}

func (tableSkewScraper) Name() string { return "table_skew" }

func (tableSkewScraper) Help() string {
	return "skewed tables per database by segment size (expensive, connects to each database)"
}

func (tableSkewScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	querySql := skewTableSql_V7
	if ver < 7 {
		querySql = skewTableSql_V6
	}

	names, err := listDatabases(ctx, db)
	if err != nil {
		return err
	}

	errs := make([]error, 0)
	for _, dbname := range names {
		err := withDatabase(ctx, dbname, func(conn *sql.DB) error {
			return queryEach(ctx, conn, querySql, func(rows *sql.Rows) error {
				var schema, table, sizePretty string
				var ratio, size float64
				if err := rows.Scan(&schema, &table, &ratio, &sizePretty, &size); err != nil {
					return err
				}
				ch <- prometheus.MustNewConstMetric(skewTableDesc, prometheus.GaugeValue, ratio, dbname, schema, table, sizePretty)
				ch <- prometheus.MustNewConstMetric(skewTableBytesDesc, prometheus.GaugeValue, size, dbname, schema, table)
				return nil
			}, options.TableSkewMinSizeMB, options.TableHealthLimit)
		})
		if err != nil {
			errs = append(errs, err)
		}
	}
	return combineErr(errs...)
}
