package collector

import (
	"context"
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
)

// Scraper is a unit of metric collection. Each scraper runs one or more SQL
// statements against the coordinator and sends the results to ch.
type Scraper interface {
	// Name is the unique short name of the scraper. It is also used for the
	// --collector.<name> command line flag.
	Name() string

	// Help is a one line description used for the command line flag.
	Help() string

	// Scrape collects metrics. ver is the major version of the database
	// (5, 6, 7, ...). ctx carries the per-scraper timeout.
	Scrape(ctx context.Context, db *sql.DB, ch chan<- prometheus.Metric, ver int) error
}
