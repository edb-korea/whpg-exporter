package collector

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"github.com/prometheus/client_golang/prometheus"

	"greenplum-exporter/stopwatch"
)

// Options holds tunables shared by the scrapers.
type Options struct {
	// ScrapeTimeout is the timeout applied to each scraper.
	ScrapeTimeout time.Duration
	// LongRunningQuerySeconds is the threshold for greenplum_cluster_queries_long_running.
	LongRunningQuerySeconds int
	// TableHealthLimit is the max number of tables per database reported by the table_health scraper.
	TableHealthLimit int
	// TableHealthMinDeadRatio is the min dead tuple ratio (percent) for a table to be reported.
	TableHealthMinDeadRatio float64
	// TableSkewMinSizeMB is the min table size for the table_skew scraper.
	TableSkewMinSizeMB int
	// LockQueryLength truncates the query label of greenplum_server_locks_table_detail (0 = no limit).
	LockQueryLength int
	// ExcludeDatabases is skipped by the per-database scrapers.
	ExcludeDatabases []string
}

var (
	options = Options{
		ScrapeTimeout:           30 * time.Second,
		LongRunningQuerySeconds: 120,
		TableHealthLimit:        20,
		TableHealthMinDeadRatio: 10,
		LockQueryLength:         512,
		TableSkewMinSizeMB:      1024,
	}

	// dataSourceName is the DSN of the coordinator (set by NewCollector).
	dataSourceName string
)

// VersionInfo describes the connected cluster.
type VersionInfo struct {
	Edition       string // "WarehousePG", "Greenplum Database", ...
	Version       string // "7.6.2"
	Major         int    // 7
	ServerVersion string // underlying PostgreSQL version, "12.12"
	Full          string // output of version()
}

// version() of WHPG 7 looks like:
//
//	PostgreSQL 12.12 (Greenplum Database 7.6.2-WHPG build commit:...) ... WarehousePG
var versionRe = regexp.MustCompile(`(Greenplum Database|WarehousePG|Cloudberry Database|Apache Cloudberry)\s+(\d+)\.(\d+)\.(\d+)`)

// parseVersion extracts the version information from the output of version()
// and server_version_num.
func parseVersion(full string, serverVersionNum int) VersionInfo {
	vi := VersionInfo{Full: full}

	if m := versionRe.FindStringSubmatch(full); m != nil {
		vi.Edition = m[1]
		vi.Version = m[2] + "." + m[3] + "." + m[4]
		vi.Major, _ = strconv.Atoi(m[2])
	}

	if regexp.MustCompile(`(?i)WHPG|WarehousePG`).MatchString(full) {
		vi.Edition = "WarehousePG"
	}

	if serverVersionNum > 0 {
		if serverVersionNum >= 100000 {
			vi.ServerVersion = fmt.Sprintf("%d.%d", serverVersionNum/10000, serverVersionNum%10000)
		} else {
			vi.ServerVersion = fmt.Sprintf("%d.%d.%d", serverVersionNum/10000, serverVersionNum/100%100, serverVersionNum%100)
		}
	}

	// Fall back to the PostgreSQL version when the product version can not be
	// parsed: GP5 = PG 8.3, GP6 = PG 9.4, GP7/WHPG7 = PG 12.
	if vi.Major == 0 {
		switch {
		case serverVersionNum >= 120000:
			vi.Major = 7
		case serverVersionNum >= 90400:
			vi.Major = 6
		case serverVersionNum > 0:
			vi.Major = 5
		}
	}
	if vi.Edition == "" {
		vi.Edition = "unknown"
	}

	return vi
}

// GreenPlumCollector implements prometheus.Collector.
type GreenPlumCollector struct {
	mu sync.Mutex

	db       *sql.DB
	version  VersionInfo
	metrics  *ExporterMetrics
	scrapers []Scraper
}

var (
	scraperSuccessDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystemExporter, "scraper_success"),
		"Whether the last run of the scraper succeeded (1) or failed (0)",
		[]string{"scraper"}, nil,
	)

	scraperDurationDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystemExporter, "scraper_duration_seconds"),
		"Duration of the last run of the scraper",
		[]string{"scraper"}, nil,
	)

	buildInfoDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemCluster, "version_info"),
		"Version information of the connected cluster (always 1)",
		[]string{"edition", "version", "major", "server_version"}, nil,
	)
)

// NewCollector creates the collector. dsn is the data source of the coordinator.
func NewCollector(dsn string, enabledScrapers []Scraper, opts Options) *GreenPlumCollector {
	dataSourceName = dsn
	options = opts

	return &GreenPlumCollector{
		metrics:  NewMetrics(),
		scrapers: enabledScrapers,
	}
}

// Describe implements prometheus.Collector.
func (c *GreenPlumCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.metrics.greenPlumUp.Desc()
	ch <- c.metrics.scrapeDuration.Desc()
	ch <- c.metrics.totalScraped.Desc()
	ch <- c.metrics.totalError.Desc()
}

// Collect implements prometheus.Collector.
func (c *GreenPlumCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.scrape(ch)

	ch <- c.metrics.totalScraped
	ch <- c.metrics.totalError
	ch <- c.metrics.scrapeDuration
	ch <- c.metrics.greenPlumUp
}

func (c *GreenPlumCollector) scrape(ch chan<- prometheus.Metric) {
	start := time.Now()
	watch := stopwatch.New("scrape")

	c.metrics.totalScraped.Inc()

	watch.MustStart("check connection")
	err := c.ensureConnection()
	watch.MustStop()

	if err != nil {
		c.metrics.totalError.Inc()
		c.metrics.scrapeDuration.Set(time.Since(start).Seconds())
		c.metrics.greenPlumUp.Set(0)
		logger.Error("check database connection failed", "err", err)
		return
	}

	c.metrics.greenPlumUp.Set(1)

	ch <- prometheus.MustNewConstMetric(buildInfoDesc, prometheus.GaugeValue, 1,
		c.version.Edition, c.version.Version, strconv.Itoa(c.version.Major), c.version.ServerVersion)

	for _, scraper := range c.scrapers {
		logger.Debug("scraping start", "scraper", scraper.Name())

		ctx, cancel := context.WithTimeout(context.Background(), options.ScrapeTimeout)
		scraperStart := time.Now()
		watch.MustStart("scraping: " + scraper.Name())
		err := scraper.Scrape(ctx, c.db, ch, c.version.Major)
		watch.MustStop()
		cancel()

		ch <- prometheus.MustNewConstMetric(scraperDurationDesc, prometheus.GaugeValue, time.Since(scraperStart).Seconds(), scraper.Name())
		if err != nil {
			c.metrics.totalError.Inc()
			ch <- prometheus.MustNewConstMetric(scraperSuccessDesc, prometheus.GaugeValue, 0, scraper.Name())
			logger.Error("scraper failed", "scraper", scraper.Name(), "err", err)
		} else {
			ch <- prometheus.MustNewConstMetric(scraperSuccessDesc, prometheus.GaugeValue, 1, scraper.Name())
		}

		logger.Debug("scraping end", "scraper", scraper.Name())
	}

	c.metrics.scrapeDuration.Set(time.Since(start).Seconds())
	logger.Info("scrape finished", "elapsed", time.Since(start).String(), "detail", watch.PrettyPrint())
}

// ensureConnection makes sure c.db is a live connection pool. The pool is
// kept open between scrapes and re-created when the coordinator goes away
// (for example after a coordinator failover behind a VIP).
func (c *GreenPlumCollector) ensureConnection() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if c.db != nil {
		if err := c.detectVersion(ctx, c.db); err == nil {
			return nil
		}
		_ = c.db.Close()
		c.db = nil
	}

	db, err := sql.Open("postgres", dataSourceName)
	if err != nil {
		return err
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(30 * time.Minute)

	if err := c.detectVersion(ctx, db); err != nil {
		_ = db.Close()
		return err
	}

	logger.Info("connected", "edition", c.version.Edition, "version", c.version.Version, "major", c.version.Major,
		"server_version", c.version.ServerVersion)
	c.db = db
	return nil
}

func (c *GreenPlumCollector) detectVersion(ctx context.Context, db *sql.DB) error {
	var full string
	var serverVersionNum int
	err := db.QueryRowContext(ctx,
		`SELECT version(), current_setting('server_version_num')::int`).Scan(&full, &serverVersionNum)
	if err != nil {
		// GP5 (PG 8.2) has no server_version_num cast issues, but be lenient.
		if err2 := db.QueryRowContext(ctx, `SELECT version()`).Scan(&full); err2 != nil {
			return err
		}
	}

	c.version = parseVersion(full, serverVersionNum)
	if c.version.Major == 0 {
		return fmt.Errorf("unable to detect the Greenplum/WarehousePG version from %q", full)
	}
	return nil
}
