package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Data skew scraper (WEM: data_skew_cv.sql).
 *
 * Coefficient of variation (stddev / avg) of the number of pg_class entries
 * per segment of the database the exporter is connected to. It is the same
 * figure WEM shows as whpg.data_skew.cv; it detects catalog / object count
 * imbalance between segments, not row level data skew of a table (see the
 * table_skew scraper for that).
 */

const (
	dataSkewCvSql = `
		SELECT COALESCE(stddev(cnt)::float8 / NULLIF(avg(cnt)::float8, 0), 0)::float8
		FROM (SELECT gp_segment_id, count(*) AS cnt FROM gp_dist_random('pg_class') GROUP BY gp_segment_id) t`
)

var (
	dataSkewCvDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "data_skew_cv"),
		"Coefficient of variation of pg_class entries per segment (WEM whpg.data_skew.cv)",
		nil, nil,
	)
)

func NewDataSkewScraper() Scraper {
	return dataSkewScraper{}
}

type dataSkewScraper struct{}

func (dataSkewScraper) Name() string { return "data_skew" }

func (dataSkewScraper) Help() string { return "WEM style catalog skew coefficient of variation" }

func (dataSkewScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	var cv float64
	if err := queryOne(ctx, db, dataSkewCvSql, &cv); err != nil {
		return err
	}
	ch <- prometheus.MustNewConstMetric(dataSkewCvDesc, prometheus.GaugeValue, cv)
	return nil
}
