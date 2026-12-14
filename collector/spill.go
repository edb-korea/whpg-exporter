package collector

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

/**
 * Spill (workfile) scraper (WEM: spill_file_db_details.sql, spill_file_seg_details.sql).
 * Reports the workfiles currently in use by running queries.
 */

const (
	spillByDatabaseSql = `
		SELECT COALESCE(datname, ''), COALESCE(sum(numfiles), 0)::float8, COALESCE(sum(size), 0)::float8
		FROM gp_toolkit.gp_workfile_entries
		GROUP BY 1`

	spillBySegmentSql = `
		SELECT sc.content, sc.hostname,
		       COALESCE(sum(wf.numfiles), 0)::float8, COALESCE(sum(wf.size), 0)::float8
		FROM gp_segment_configuration sc
		LEFT JOIN gp_toolkit.gp_workfile_entries wf ON wf.segid = sc.content
		WHERE sc.role = 'p'
		GROUP BY sc.content, sc.hostname`
)

var (
	spillDBFilesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemSpill, "files"),
		"Number of spill (work) files in use per database (WEM whpg.spill.files_total)",
		[]string{"dbname"}, nil,
	)

	spillDBBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemSpill, "bytes"),
		"Size of spill (work) files in use per database (WEM whpg.spill.bytes_total)",
		[]string{"dbname"}, nil,
	)

	spillSegFilesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemSpill, "segment_files"),
		"Number of spill (work) files in use per primary segment (WEM whpg.spill.files_by_segment)",
		[]string{"content", "hostname"}, nil,
	)

	spillSegBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subSystemSpill, "segment_bytes"),
		"Size of spill (work) files in use per primary segment (WEM whpg.spill.bytes_by_segment)",
		[]string{"content", "hostname"}, nil,
	)
)

func NewSpillScraper() Scraper {
	return spillScraper{}
}

type spillScraper struct{}

func (spillScraper) Name() string { return "spill" }

func (spillScraper) Help() string {
	return "spill (workfile) files and bytes per database and per segment"
}

func (spillScraper) Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error {
	if ver < 6 {
		return nil
	}

	errD := queryEach(ctx, db, spillByDatabaseSql, func(rows *sql.Rows) error {
		var dbname string
		var files, size float64
		if err := rows.Scan(&dbname, &files, &size); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(spillDBFilesDesc, prometheus.GaugeValue, files, dbname)
		ch <- prometheus.MustNewConstMetric(spillDBBytesDesc, prometheus.GaugeValue, size, dbname)
		return nil
	})

	errS := queryEach(ctx, db, spillBySegmentSql, func(rows *sql.Rows) error {
		var content int
		var hostname string
		var files, size float64
		if err := rows.Scan(&content, &hostname, &files, &size); err != nil {
			return err
		}
		c := strconv.Itoa(content)
		ch <- prometheus.MustNewConstMetric(spillSegFilesDesc, prometheus.GaugeValue, files, c, hostname)
		ch <- prometheus.MustNewConstMetric(spillSegBytesDesc, prometheus.GaugeValue, size, c, hostname)
		return nil
	})

	return combineErr(errD, errS)
}
