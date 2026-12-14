package collector

import (
	"context"
	"database/sql"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Cluster state scraper: reachability, version, coordinator/standby host,
 * uptime, standby replication and configuration reload time.
 */

const (
	checkStateSql  = `SELECT count(1) FROM gp_dist_random('gp_id')`
	versionSql     = `SELECT COALESCE((SELECT (regexp_matches(version(), '(?:Greenplum Database|WarehousePG|Cloudberry Database|Apache Cloudberry)\s+(\d+\.\d+\.\d+)'))[1]), '')`
	masterNameSql  = `SELECT hostname FROM gp_segment_configuration WHERE content = -1 AND role = 'p'`
	standbyNameSql = `SELECT hostname FROM gp_segment_configuration WHERE content = -1 AND role = 'm'`
	upTimeSql      = `SELECT extract(epoch FROM now() - pg_postmaster_start_time())`
	syncSql        = `SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'`

	configLoadTimeSql_V6 = `SELECT pg_conf_load_time()`
	configLoadTimeSql_V5 = `SELECT '2020-06-16 22:09:47.078+08'::timestamp AS pg_conf_load_time`
)

var (
	stateDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "state"),
		"Whether the cluster is accessible (all segments answer gp_dist_random)",
		[]string{"version", "master", "standby"},
		nil,
	)

	upTimeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "uptime"),
		"Duration in seconds since the coordinator was started",
		nil,
		nil,
	)

	syncDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "sync"),
		"Number of streaming replication connections of the coordinator (1 = standby is streaming)",
		nil,
		nil,
	)

	configLoadTimeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "config_last_load_time_seconds"),
		"Timestamp of the last configuration reload",
		nil,
		nil,
	)
)

func NewClusterStateScraper() Scraper {
	return &clusterStateScraper{}
}

type clusterStateScraper struct{}

func (clusterStateScraper) Name() string { return "cluster_state" }

func (clusterStateScraper) Help() string {
	return "cluster reachability, version, coordinator/standby, uptime, standby sync"
}

func (clusterStateScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	var count int
	if err := queryOne(ctx, db, checkStateSql, &count); err != nil {
		ch <- prometheus.MustNewConstMetric(stateDesc, prometheus.GaugeValue, 0, "", "", "")
		return err
	}

	var version, master string
	var standby sql.NullString
	var upTime, sync float64
	var configLoadTime time.Time

	errV := queryOne(ctx, db, versionSql, &version)
	errM := queryOne(ctx, db, masterNameSql, &master)
	errS := queryOne(ctx, db, standbyNameSql, &standby)
	if errS == sql.ErrNoRows { // no standby configured
		errS = nil
	}
	errU := queryOne(ctx, db, upTimeSql, &upTime)
	errW := queryOne(ctx, db, syncSql, &sync)

	configSql := configLoadTimeSql_V6
	if ver < 6 {
		configSql = configLoadTimeSql_V5
	}
	errY := queryOne(ctx, db, configSql, &configLoadTime)

	ch <- prometheus.MustNewConstMetric(stateDesc, prometheus.GaugeValue, 1, version, master, standby.String)
	if errU == nil {
		ch <- prometheus.MustNewConstMetric(upTimeDesc, prometheus.GaugeValue, upTime)
	}
	if errW == nil {
		ch <- prometheus.MustNewConstMetric(syncDesc, prometheus.GaugeValue, sync)
	}
	if errY == nil {
		ch <- prometheus.MustNewConstMetric(configLoadTimeDesc, prometheus.GaugeValue, float64(configLoadTime.UTC().Unix()))
	}

	return combineErr(errV, errM, errS, errU, errW, errY)
}
