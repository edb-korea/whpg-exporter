package collector

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Max connections scraper: max_connections - superuser_reserved_connections
 * of the coordinator.
 */

const (
	maxConnectionsSql = `SHOW max_connections`
	suReservedSql     = `SHOW superuser_reserved_connections`
)

var (
	maxConnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "max_connections"),
		"Max connections available to normal users (max_connections - superuser_reserved_connections)",
		nil, nil,
	)
)

func NewMaxConnScraper() Scraper {
	return maxConnScraper{}
}

type maxConnScraper struct{}

func (maxConnScraper) Name() string { return "max_connections" }

func (maxConnScraper) Help() string { return "max connections of the coordinator" }

func (maxConnScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	maxConn, err := showSetting(ctx, db, maxConnectionsSql)
	if err != nil {
		return err
	}

	reserved, err := showSetting(ctx, db, suReservedSql)
	if err != nil {
		logger.Warn("unable to read superuser_reserved_connections", "err", err)
	}

	ch <- prometheus.MustNewConstMetric(maxConnDesc, prometheus.GaugeValue, maxConn-reserved)
	return nil
}

func showSetting(ctx context.Context, db *sql.DB, query string) (float64, error) {
	var s string
	if err := queryOne(ctx, db, query, &s); err != nil {
		return 0, err
	}
	return strconv.ParseFloat(s, 64)
}
