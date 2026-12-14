package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Connections per database user and per client address.
 */

const (
	connectionsByUserSql_V7 = `SELECT COALESCE(usename, ''),
		  count(*) total,
		  count(*) FILTER (WHERE state <> 'active') idle,
		  count(*) FILTER (WHERE state = 'active') active
		FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'
		GROUP BY 1`
	connectionsByUserSql_V6 = `SELECT COALESCE(usename, ''),
		  count(*) total,
		  count(*) FILTER (WHERE state <> 'active') idle,
		  count(*) FILTER (WHERE state = 'active') active
		FROM pg_stat_activity WHERE pid <> pg_backend_pid()
		GROUP BY 1`
	connectionsByUserSql_V5 = `SELECT COALESCE(usename, ''),
		  count(*) total,
		  sum(CASE WHEN current_query = '<IDLE>' THEN 1 ELSE 0 END) idle,
		  sum(CASE WHEN current_query <> '<IDLE>' THEN 1 ELSE 0 END) active
		FROM pg_stat_activity WHERE procpid <> pg_backend_pid()
		GROUP BY 1`

	connectionsByClientAddressSql_V7 = `SELECT COALESCE(host(client_addr), 'local'),
		  count(*) total,
		  count(*) FILTER (WHERE state <> 'active') idle,
		  count(*) FILTER (WHERE state = 'active') active
		FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'
		GROUP BY 1`
	connectionsByClientAddressSql_V6 = `SELECT COALESCE(host(client_addr), 'local'),
		  count(*) total,
		  count(*) FILTER (WHERE state <> 'active') idle,
		  count(*) FILTER (WHERE state = 'active') active
		FROM pg_stat_activity WHERE pid <> pg_backend_pid()
		GROUP BY 1`
	connectionsByClientAddressSql_V5 = `SELECT COALESCE(host(client_addr), 'local'),
		  count(*) total,
		  sum(CASE WHEN current_query = '<IDLE>' THEN 1 ELSE 0 END) idle,
		  sum(CASE WHEN current_query <> '<IDLE>' THEN 1 ELSE 0 END) active
		FROM pg_stat_activity WHERE procpid <> pg_backend_pid()
		GROUP BY 1`
)

var (
	totalPerUserDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "total_connections_per_user"),
		"Total connections of the database user",
		[]string{"usename"}, nil,
	)

	activePerUserDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "active_connections_per_user"),
		"Active connections of the database user",
		[]string{"usename"}, nil,
	)

	idlePerUserDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "idle_connections_per_user"),
		"Idle connections of the database user",
		[]string{"usename"}, nil,
	)

	totalPerClientDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "total_connections_per_client"),
		"Total connections from the client address",
		[]string{"client"}, nil,
	)

	activePerClientDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "active_connections_per_client"),
		"Active connections from the client address",
		[]string{"client"}, nil,
	)

	idlePerClientDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "idle_connections_per_client"),
		"Idle connections from the client address",
		[]string{"client"}, nil,
	)

	totalCountClientDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "total_client_count"),
		"Number of distinct client addresses connected",
		nil, nil,
	)

	totalCountOnlineUsersDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "total_online_user_count"),
		"Number of distinct database users connected",
		nil, nil,
	)
)

func NewConnDetailScraper() Scraper {
	return connectionsDetailScraper{}
}

type connectionsDetailScraper struct{}

func (connectionsDetailScraper) Name() string { return "connections_detail" }

func (connectionsDetailScraper) Help() string { return "connections per user and per client address" }

func (connectionsDetailScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	userSql, clientSql := connectionsByUserSql_V7, connectionsByClientAddressSql_V7
	switch {
	case ver < 6:
		userSql, clientSql = connectionsByUserSql_V5, connectionsByClientAddressSql_V5
	case ver < 7:
		userSql, clientSql = connectionsByUserSql_V6, connectionsByClientAddressSql_V6
	}

	errU := scrapeConnectionGroups(ctx, db, ch, userSql, totalPerUserDesc, idlePerUserDesc, activePerUserDesc, totalCountOnlineUsersDesc)
	errC := scrapeConnectionGroups(ctx, db, ch, clientSql, totalPerClientDesc, idlePerClientDesc, activePerClientDesc, totalCountClientDesc)

	return combineErr(errU, errC)
}

func scrapeConnectionGroups(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, query string,
	totalDesc, idleDesc, activeDesc, countDesc *prometheus.Desc) error {

	groups := 0
	err := queryEach(ctx, db, query, func(rows *sql.Rows) error {
		var key string
		var total, idle, active float64

		if err := rows.Scan(&key, &total, &idle, &active); err != nil {
			return err
		}

		ch <- prometheus.MustNewConstMetric(totalDesc, prometheus.GaugeValue, total, key)
		ch <- prometheus.MustNewConstMetric(idleDesc, prometheus.GaugeValue, idle, key)
		ch <- prometheus.MustNewConstMetric(activeDesc, prometheus.GaugeValue, active, key)
		groups++
		return nil
	})
	if err != nil {
		return err
	}

	ch <- prometheus.MustNewConstMetric(countDesc, prometheus.GaugeValue, float64(groups))
	return nil
}
