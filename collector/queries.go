package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 *  SQL查询信息抓取器
 */

const (
	// requires a connection to the gpperfmon database
	queriesSql = `select * from database_now;`
)

var (
	totalQueriesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "total_queries"),
		"The total number of queries in Greenplum Database at data collection time",
		nil, nil,
	)

	runningQueriesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "running_queries"),
		"The number of active queries running at data collection time",
		nil, nil,
	)

	queuedQueriesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "queued_queries"),
		"The number of queries waiting in a resource group or resource queue",
		nil, nil,
	)
)

func NewQueryScraper() Scraper {
	return queriesScraper{}
}

type queriesScraper struct{}

func (queriesScraper) Name() string { return "gpperfmon_queries" }

func (queriesScraper) Help() string {
	return "gpperfmon database_now: total/running/queued queries (GP5/6 only)"
}

func (queriesScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	// gpperfmon was removed in Greenplum 7 / WarehousePG 7.
	if ver >= 7 {
		logger.Debug("gpperfmon is not available on 7.x, skip", "scraper", "gpperfmon_queries")
		return nil
	}

	logger.Debug("query database", "sql", queriesSql)
	rows, err := db.QueryContext(ctx, queriesSql)

	if err != nil {
		return err
	}

	defer rows.Close()

	for rows.Next() {
		var cTime string
		var total, running, queued sql.NullFloat64
		err = rows.Scan(&cTime, &total, &running, &queued)

		if err != nil {
			return err
		}

		ch <- prometheus.MustNewConstMetric(totalQueriesDesc, prometheus.GaugeValue, total.Float64)
		ch <- prometheus.MustNewConstMetric(runningQueriesDesc, prometheus.GaugeValue, running.Float64)
		ch <- prometheus.MustNewConstMetric(queuedQueriesDesc, prometheus.GaugeValue, queued.Float64)

		return nil
	}

	return sql.ErrNoRows
}
