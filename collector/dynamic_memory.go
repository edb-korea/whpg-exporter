package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 *  实时动态内存抓取器
 */

const (
	// requires a connection to the gpperfmon database
	dynamicMemorySql = `select hostname, dynamic_memory_used_mb, dynamic_memory_available_mb from  memory_info order by 1 DESC limit 1;`
)

var (
	dynamicMemUsedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "dynamic_memory_used_mb"),
		"The amount of dynamic memory in MB allocated to query processes running on this segment host",
		[]string{"hostname"}, nil,
	)

	dynamicMemAvailableDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemNode, "dynamic_memory_available_mb"),
		"The amount of additional dynamic memory (in MB) available to the query processes running on this segment host",
		[]string{"hostname"}, nil,
	)
)

func NewDynamicMemoryScraper() Scraper {
	return &dynamicMemoryScraper{}
}

type dynamicMemoryScraper struct{}

func (dynamicMemoryScraper) Name() string { return "dynamic_memory" }

func (dynamicMemoryScraper) Help() string {
	return "gpperfmon memory_info: dynamic memory per host (GP5/6 only)"
}

func (dynamicMemoryScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	// gpperfmon was removed in Greenplum 7 / WarehousePG 7.
	if ver >= 7 {
		logger.Debug("gpperfmon is not available on 7.x, skip", "scraper", "dynamic_memory")
		return nil
	}

	logger.Debug("query database", "sql", dynamicMemorySql)
	rows, err := db.QueryContext(ctx, dynamicMemorySql)

	if err != nil {
		return err
	}

	defer rows.Close()

	errs := make([]error, 0)
	for rows.Next() {
		var hostname string
		var used, available float64
		err = rows.Scan(&hostname, &used, &available)

		if err != nil {
			errs = append(errs, err)
			continue
		}

		ch <- prometheus.MustNewConstMetric(dynamicMemUsedDesc, prometheus.GaugeValue, used, hostname)
		ch <- prometheus.MustNewConstMetric(dynamicMemAvailableDesc, prometheus.GaugeValue, available, hostname)
	}

	return combineErr(errs...)
}
