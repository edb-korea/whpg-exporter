package collector

import (
	"context"
	"database/sql"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Resource group scraper (gp_toolkit.gp_resgroup_status / gp_resgroup_status_per_host).
 * Only runs when gp_resource_manager is 'group' (GP6) or 'group' / 'group-v2' (WHPG 7).
 */

const (
	resourceManagerSql = `SELECT current_setting('gp_resource_manager')`

	resGroupStatusSql_V7 = `
		SELECT s.groupname,
		       COALESCE(NULLIF(c.concurrency, '')::float8, 0),
		       COALESCE(NULLIF(c.cpu_max_percent, '')::float8, 0),
		       COALESCE(NULLIF(c.memory_quota, '')::float8, -1),
		       s.num_running, s.num_queueing, s.num_queued, s.num_executed,
		       COALESCE(EXTRACT(EPOCH FROM s.total_queue_duration), 0)
		FROM gp_toolkit.gp_resgroup_status s
		JOIN gp_toolkit.gp_resgroup_config c ON s.groupid = c.groupid`
	resGroupStatusSql_V6 = `
		SELECT s.rsgname,
		       COALESCE(NULLIF(c.concurrency, '')::float8, 0),
		       COALESCE(NULLIF(c.cpu_rate_limit, '')::float8, 0),
		       -1::float8,
		       s.num_running, s.num_queueing, s.num_queued, s.num_executed,
		       COALESCE(EXTRACT(EPOCH FROM s.total_queue_duration), 0)
		FROM gp_toolkit.gp_resgroup_status s
		JOIN gp_toolkit.gp_resgroup_config c ON s.groupid = c.groupid`

	resGroupPerHostSql_V7 = `SELECT hostname, groupname, COALESCE(cpu_usage, 0)::float8, COALESCE(memory_usage, 0)::float8
	                         FROM gp_toolkit.gp_resgroup_status_per_host`
	resGroupPerHostSql_V6 = `SELECT hostname, rsgname, COALESCE(cpu, 0)::float8, COALESCE(memory_used, 0)::float8
	                         FROM gp_toolkit.gp_resgroup_status_per_host`
)

var resGroupLabels = []string{"groupname"}

func newResGroupDesc(name, help string) *prometheus.Desc {
	return prometheus.NewDesc(prometheus.BuildFQName(namespace, subSystemResGroup, name), help, resGroupLabels, nil)
}

var (
	resGroupConcurrencyDesc  = newResGroupDesc("concurrency", "Configured max concurrent transactions of the resource group")
	resGroupCPUMaxDesc       = newResGroupDesc("cpu_max_percent", "Configured CPU limit of the resource group (cpu_max_percent / GP6 cpu_rate_limit)")
	resGroupMemoryQuotaDesc  = newResGroupDesc("memory_quota_mb", "Configured memory quota of the resource group in MB (-1 = not set)")
	resGroupRunningDesc      = newResGroupDesc("running_queries", "Number of queries running in the resource group")
	resGroupQueueingDesc     = newResGroupDesc("queued_queries", "Number of queries waiting in the resource group queue")
	resGroupQueuedTotalDesc  = newResGroupDesc("queued_total", "Number of queries that have been queued since the cluster started")
	resGroupExecutedDesc     = newResGroupDesc("executed_total", "Number of queries executed since the cluster started")
	resGroupQueueSecondsDesc = newResGroupDesc("queue_seconds_total", "Total time queries spent in the queue since the cluster started")

	resGroupHostCPUDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemResGroup, "host_cpu_usage_percent"),
		"Real-time CPU usage of the resource group on each host (percent)",
		[]string{"hostname", "groupname"}, nil,
	)

	resGroupHostMemoryDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemResGroup, "host_memory_usage_mb"),
		"Real-time memory usage of the resource group on each host (MB)",
		[]string{"hostname", "groupname"}, nil,
	)
)

func NewResourceGroupScraper() Scraper {
	return resourceGroupScraper{}
}

type resourceGroupScraper struct{}

func (resourceGroupScraper) Name() string { return "resource_group" }

func (resourceGroupScraper) Help() string {
	return "resource group config, running/queued queries and per host CPU/memory usage"
}

func resourceManager(ctx context.Context, db *sql.DB) (string, error) {
	var rm string
	err := queryOne(ctx, db, resourceManagerSql, &rm)
	return rm, err
}

func (resourceGroupScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	rm, err := resourceManager(ctx, db)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(rm, "group") {
		logger.Debug("resource groups are not enabled, skip", "gp_resource_manager", rm)
		return nil
	}

	statusSql, perHostSql := resGroupStatusSql_V7, resGroupPerHostSql_V7
	if ver < 7 {
		statusSql, perHostSql = resGroupStatusSql_V6, resGroupPerHostSql_V6
	}

	errS := queryEach(ctx, db, statusSql, func(rows *sql.Rows) error {
		var name string
		var concurrency, cpuMax, memoryQuota, running, queueing, queued, executed, queueSeconds float64
		if err := rows.Scan(&name, &concurrency, &cpuMax, &memoryQuota, &running, &queueing, &queued, &executed, &queueSeconds); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(resGroupConcurrencyDesc, prometheus.GaugeValue, concurrency, name)
		ch <- prometheus.MustNewConstMetric(resGroupCPUMaxDesc, prometheus.GaugeValue, cpuMax, name)
		if ver >= 7 {
			ch <- prometheus.MustNewConstMetric(resGroupMemoryQuotaDesc, prometheus.GaugeValue, memoryQuota, name)
		}
		ch <- prometheus.MustNewConstMetric(resGroupRunningDesc, prometheus.GaugeValue, running, name)
		ch <- prometheus.MustNewConstMetric(resGroupQueueingDesc, prometheus.GaugeValue, queueing, name)
		ch <- prometheus.MustNewConstMetric(resGroupQueuedTotalDesc, prometheus.CounterValue, queued, name)
		ch <- prometheus.MustNewConstMetric(resGroupExecutedDesc, prometheus.CounterValue, executed, name)
		ch <- prometheus.MustNewConstMetric(resGroupQueueSecondsDesc, prometheus.CounterValue, queueSeconds, name)
		return nil
	})

	errH := queryEach(ctx, db, perHostSql, func(rows *sql.Rows) error {
		var host, name string
		var cpu, mem float64
		if err := rows.Scan(&host, &name, &cpu, &mem); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(resGroupHostCPUDesc, prometheus.GaugeValue, cpu, strings.TrimSpace(host), name)
		ch <- prometheus.MustNewConstMetric(resGroupHostMemoryDesc, prometheus.GaugeValue, mem, strings.TrimSpace(host), name)
		return nil
	})

	return combineErr(errS, errH)
}
