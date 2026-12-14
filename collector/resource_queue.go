package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Resource queue scraper (gp_toolkit.gp_resqueue_status, also used by WEM).
 * Only runs when gp_resource_manager is 'queue'.
 */

const (
	resQueueStatusSql = `
		SELECT rsqname,
		       COALESCE(rsqcountlimit, -1)::float8, COALESCE(rsqcountvalue, 0)::float8,
		       COALESCE(rsqcostlimit, -1)::float8, COALESCE(rsqcostvalue, 0)::float8,
		       COALESCE(rsqmemorylimit, -1)::float8, COALESCE(rsqmemoryvalue, 0)::float8,
		       COALESCE(rsqwaiters, 0)::float8, COALESCE(rsqholders, 0)::float8
		FROM gp_toolkit.gp_resqueue_status`
)

var resQueueLabels = []string{"queue"}

func newResQueueDesc(name, help string) *prometheus.Desc {
	return prometheus.NewDesc(prometheus.BuildFQName(namespace, subSystemResQueue, name), help, resQueueLabels, nil)
}

var (
	resQueueCountLimitDesc = newResQueueDesc("active_statements_limit", "ACTIVE_STATEMENTS limit of the resource queue (-1 = no limit)")
	resQueueCountValueDesc = newResQueueDesc("active_statements", "Number of active statements in the resource queue")
	resQueueCostLimitDesc  = newResQueueDesc("cost_limit", "MAX_COST limit of the resource queue (-1 = no limit)")
	resQueueCostValueDesc  = newResQueueDesc("cost_value", "Total cost of the statements in the resource queue")
	resQueueMemLimitDesc   = newResQueueDesc("memory_limit_bytes", "MEMORY_LIMIT of the resource queue (-1 = no limit)")
	resQueueMemValueDesc   = newResQueueDesc("memory_used_bytes", "Memory used by the statements in the resource queue")
	resQueueWaitersDesc    = newResQueueDesc("waiters", "Number of statements waiting in the resource queue")
	resQueueHoldersDesc    = newResQueueDesc("holders", "Number of statements holding a slot of the resource queue")
)

func NewResourceQueueScraper() Scraper {
	return resourceQueueScraper{}
}

type resourceQueueScraper struct{}

func (resourceQueueScraper) Name() string { return "resource_queue" }

func (resourceQueueScraper) Help() string {
	return "resource queue limits, active statements and waiters (gp_resource_manager=queue)"
}

func (resourceQueueScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	rm, err := resourceManager(ctx, db)
	if err != nil {
		return err
	}
	if rm != "queue" {
		logger.Debug("resource queues are not enabled, skip", "gp_resource_manager", rm)
		return nil
	}

	return queryEach(ctx, db, resQueueStatusSql, func(rows *sql.Rows) error {
		var name string
		var countLimit, countValue, costLimit, costValue, memLimit, memValue, waiters, holders float64
		if err := rows.Scan(&name, &countLimit, &countValue, &costLimit, &costValue, &memLimit, &memValue, &waiters, &holders); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(resQueueCountLimitDesc, prometheus.GaugeValue, countLimit, name)
		ch <- prometheus.MustNewConstMetric(resQueueCountValueDesc, prometheus.GaugeValue, countValue, name)
		ch <- prometheus.MustNewConstMetric(resQueueCostLimitDesc, prometheus.GaugeValue, costLimit, name)
		ch <- prometheus.MustNewConstMetric(resQueueCostValueDesc, prometheus.GaugeValue, costValue, name)
		ch <- prometheus.MustNewConstMetric(resQueueMemLimitDesc, prometheus.GaugeValue, memLimit, name)
		ch <- prometheus.MustNewConstMetric(resQueueMemValueDesc, prometheus.GaugeValue, memValue, name)
		ch <- prometheus.MustNewConstMetric(resQueueWaitersDesc, prometheus.GaugeValue, waiters, name)
		ch <- prometheus.MustNewConstMetric(resQueueHoldersDesc, prometheus.GaugeValue, holders, name)
		return nil
	})
}
