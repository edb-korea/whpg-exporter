package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 *  存储磁盘抓取器
 */

const (
	// requires a connection to the gpperfmon database
	fileSystemSql = `select * from diskspace_now;`
)

var (
	fsTotalDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "fs_total_bytes"),
		"Total bytes in the file system",
		[]string{"hostname", "filesystem"}, nil,
	)

	fsUsedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "fs_used_bytes"),
		"Total bytes used in the file system",
		[]string{"hostname", "filesystem"}, nil,
	)

	fsAvailableDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "fs_available_bytes"),
		"Total bytes available in the file system",
		[]string{"hostname", "filesystem"}, nil,
	)
)

func NewDiskScraper() Scraper {
	return diskScraper{}
}

type diskScraper struct{}

func (diskScraper) Name() string { return "diskspace" }

func (diskScraper) Help() string {
	return "gpperfmon diskspace_now: filesystem usage per host (GP5/6 only)"
}

func (diskScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	// gpperfmon was removed in Greenplum 7 / WarehousePG 7.
	if ver >= 7 {
		logger.Debug("gpperfmon is not available on 7.x, skip", "scraper", "diskspace")
		return nil
	}

	logger.Debug("query database", "sql", fileSystemSql)
	rows, err := db.QueryContext(ctx, fileSystemSql)

	if err != nil {
		return err
	}

	defer rows.Close()

	errs := make([]error, 0)

	for rows.Next() {
		var cTime, hostname, fs string
		var total, used, available float64

		err := rows.Scan(&cTime, &hostname, &fs, &total, &used, &available)

		if err != nil {
			errs = append(errs, err)
			continue
		}

		ch <- prometheus.MustNewConstMetric(fsTotalDesc, prometheus.GaugeValue, total, hostname, fs)
		ch <- prometheus.MustNewConstMetric(fsUsedDesc, prometheus.GaugeValue, used, hostname, fs)
		ch <- prometheus.MustNewConstMetric(fsAvailableDesc, prometheus.GaugeValue, available, hostname, fs)
	}

	return combineErr(errs...)
}
