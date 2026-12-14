package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Database users scraper.
 */

const (
	usersSql = `SELECT usename FROM pg_catalog.pg_user`
)

var (
	usersCountDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "users_total_count"),
		"Total number of database user accounts",
		nil, nil,
	)

	usersNameDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemServer, "users_name_list"),
		"Each database user account (always 1)",
		[]string{"username"}, nil,
	)
)

func NewUsersScraper() Scraper {
	return usersScraper{}
}

type usersScraper struct{}

func (usersScraper) Name() string { return "users" }

func (usersScraper) Help() string { return "database user accounts" }

func (usersScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	count := 0
	err := queryEach(ctx, db, usersSql, func(rows *sql.Rows) error {
		var username string
		if err := rows.Scan(&username); err != nil {
			return err
		}
		count++
		ch <- prometheus.MustNewConstMetric(usersNameDesc, prometheus.GaugeValue, 1, username)
		return nil
	})

	ch <- prometheus.MustNewConstMetric(usersCountDesc, prometheus.GaugeValue, float64(count))
	return err
}
