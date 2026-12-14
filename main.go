package main

import (
	"fmt"
	"html"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"greenplum-exporter/collector"
)

// version is overridden at build time: go build -ldflags "-X main.version=..."
var version = "2.0.0"

var (
	listenAddress         = kingpin.Flag("web.listen-address", "Address to listen on for web interface and telemetry.").Default("0.0.0.0:9297").String()
	metricPath            = kingpin.Flag("web.telemetry-path", "Path under which to expose metrics.").Default("/metrics").String()
	disableDefaultMetrics = kingpin.Flag("disableDefaultMetrics", "Do not report default metrics (go metrics and process metrics).").Default("true").Bool()

	scrapeTimeout     = kingpin.Flag("scrape.timeout", "Timeout of each scraper.").Default("30s").Duration()
	longRunningSecs   = kingpin.Flag("collector.query_activity.long-running-seconds", "Threshold of greenplum_cluster_queries_long_running.").Default("120").Int()
	tableHealthLimit  = kingpin.Flag("collector.table_health.limit", "Max number of tables per database reported by table_health / table_skew.").Default("20").Int()
	tableHealthMinPct = kingpin.Flag("collector.table_health.min-dead-ratio", "Min dead tuple ratio (percent) of a table to be reported by table_health.").Default("10").Float64()
	tableSkewMinSize  = kingpin.Flag("collector.table_skew.min-size-mb", "Min table size (MB) checked by table_skew.").Default("1024").Int()
	lockQueryLength   = kingpin.Flag("collector.locks.query-length", "Truncate the query label of greenplum_server_locks_table_detail to N characters (0 = no limit).").Default("512").Int()
	excludeDatabases  = kingpin.Flag("exclude-databases", "Comma separated databases skipped by the per-database scrapers.").Default("").String()

	logLevel  = kingpin.Flag("log.level", "Only log messages with the given severity or above. One of: [debug, info, warn, error]").Default("info").Enum("debug", "info", "warn", "error")
	logFormat = kingpin.Flag("log.format", "Output format of log messages. One of: [logfmt, json]").Default("logfmt").Enum("logfmt", "json")
)

// scraperFlag binds a scraper to its --collector.<name> flag.
type scraperFlag struct {
	scraper collector.Scraper
	enabled *bool
}

// allScrapers lists every scraper with its default state.
var allScrapers = []struct {
	scraper collector.Scraper
	enabled bool
}{
	// upstream scrapers (fixed for WHPG / GP7)
	{collector.NewClusterStateScraper(), true},
	{collector.NewSegmentScraper(), true},
	{collector.NewDatabaseSizeScraper(), true},
	{collector.NewLocksScraper(), true},
	{collector.NewConnectionsScraper(), true},
	{collector.NewMaxConnScraper(), true},
	{collector.NewConnDetailScraper(), true},
	{collector.NewUsersScraper(), false},
	{collector.NewBgWriterStateScraper(), false},

	// added: metrics of WarehousePG Enterprise Manager (WEM) and more
	{collector.NewQueryActivityScraper(), true},
	{collector.NewResourceGroupScraper(), true},
	{collector.NewResourceQueueScraper(), true},
	{collector.NewSpillScraper(), true},
	{collector.NewReplicationScraper(), true},
	{collector.NewDatabaseStatsScraper(), true},
	{collector.NewDataSkewScraper(), true},
	{collector.NewTableHealthScraper(), false},
	{collector.NewTableSkewScraper(), false},

	// legacy gpperfmon scrapers (GP5/6 only, need a connection to the gpperfmon database)
	{collector.NewSystemScraper(), false},
	{collector.NewQueryScraper(), false},
	{collector.NewDynamicMemoryScraper(), false},
	{collector.NewDiskScraper(), false},
}

func main() {
	flags := make([]scraperFlag, 0, len(allScrapers))
	for _, s := range allScrapers {
		def := "false"
		if s.enabled {
			def = "true"
		}
		help := fmt.Sprintf("Enable the %s scraper: %s (default: %s).", s.scraper.Name(), s.scraper.Help(), map[bool]string{true: "enabled", false: "disabled"}[s.enabled])
		flags = append(flags, scraperFlag{
			scraper: s.scraper,
			enabled: kingpin.Flag("collector."+s.scraper.Name(), help).Default(def).Bool(),
		})
	}

	kingpin.Version(version)
	kingpin.HelpFlag.Short('h')
	kingpin.Parse()

	logger := newLogger(*logLevel, *logFormat)
	slog.SetDefault(logger)
	collector.SetLogger(logger)

	dsn := os.Getenv("GPDB_DATA_SOURCE_URL")
	if dsn == "" {
		dsn = os.Getenv("WHPG_DATA_SOURCE_URL")
	}
	if dsn == "" {
		logger.Error("environment variable GPDB_DATA_SOURCE_URL (or WHPG_DATA_SOURCE_URL) is not set")
		os.Exit(1)
	}

	enabled := make([]collector.Scraper, 0, len(flags))
	names := make([]string, 0, len(flags))
	for _, f := range flags {
		if *f.enabled {
			enabled = append(enabled, f.scraper)
			names = append(names, f.scraper.Name())
		}
	}

	opts := collector.Options{
		ScrapeTimeout:           *scrapeTimeout,
		LongRunningQuerySeconds: *longRunningSecs,
		TableHealthLimit:        *tableHealthLimit,
		TableHealthMinDeadRatio: *tableHealthMinPct,
		TableSkewMinSizeMB:      *tableSkewMinSize,
		LockQueryLength:         *lockQueryLength,
		ExcludeDatabases:        splitList(*excludeDatabases),
	}

	mux := http.NewServeMux()
	mux.Handle(*metricPath, newHandler(dsn, enabled, opts, *disableDefaultMetrics))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	if *metricPath != "/" {
		mux.HandleFunc("/", landingPage(names))
	}

	logger.Info("starting greenplum/warehousepg exporter", "version", version, "listen", *listenAddress,
		"path", *metricPath, "scrapers", strings.Join(names, ","))

	server := &http.Server{Addr: *listenAddress, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	if err := server.ListenAndServe(); err != nil {
		logger.Error("http server stopped", "err", err)
		os.Exit(1)
	}
}

func newHandler(dsn string, scrapers []collector.Scraper, opts collector.Options, disableDefaultMetrics bool) http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collector.NewCollector(dsn, scrapers, opts))

	if !disableDefaultMetrics {
		registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}

	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

func landingPage(scrapers []string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprintf(w, `<html><head><title>Greenplum / WarehousePG Exporter</title></head><body>
<h1>Greenplum / WarehousePG Exporter %s</h1>
<p><a href="%s">Metrics</a></p>
<p>Enabled scrapers: %s</p>
</body></html>`, html.EscapeString(version), html.EscapeString(*metricPath), html.EscapeString(strings.Join(scrapers, ", ")))
	}
}

func newLogger(level, format string) *slog.Logger {
	var lv slog.Level
	_ = lv.UnmarshalText([]byte(level))
	opts := &slog.HandlerOptions{Level: lv}
	if format == "json" {
		return slog.New(slog.NewJSONHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, opts))
}

func splitList(s string) []string {
	out := make([]string, 0)
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
