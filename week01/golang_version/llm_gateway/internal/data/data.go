package data

import (
	"context"
	"net/http"
	"sync"
	"time"

	"llm_gateway/internal/conf"
	"llm_gateway/internal/data/ent"

	"github.com/go-kratos/kratos/v3/log"
	_ "github.com/go-sql-driver/mysql"
	"github.com/google/wire"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(NewData, NewTodoRepo, NewProviderFactory)

// Data holds the long-lived clients shared by repos and adapters. The database
// client is opened lazily on first use: the LLM gateway has no storage
// dependency, so the process must start even when MySQL is not running.
type Data struct {
	cfg        *conf.Data
	httpClient *http.Client

	dbOnce sync.Once
	db     *ent.Client
	dbErr  error
}

// NewData builds the shared clients without touching the database and returns
// them with a cleanup function.
func NewData(c *conf.Data) (*Data, func(), error) {
	d := &Data{
		cfg: c,
		// No client-level timeout: upstream deadlines come from the per-request
		// context (LLMRequest.timeout_seconds), which also bounds streaming.
		httpClient: &http.Client{
			Transport: http.DefaultTransport.(*http.Transport).Clone(),
		},
	}
	cleanup := func() {
		log.Info("closing the data resources")
		d.httpClient.CloseIdleConnections()
		if d.db != nil {
			if err := d.db.Close(); err != nil {
				log.Error("failed closing the database", "err", err)
			}
		}
	}
	return d, cleanup, nil
}

// HTTPClient returns the shared HTTP client used for outbound LLM requests.
func (d *Data) HTTPClient() *http.Client {
	return d.httpClient
}

// DB lazily opens the ent client configured in data.database and runs auto
// migration on first open. Repos call this per query; tests inject d.db
// directly with a SQLite client and never reach the lazy path.
func (d *Data) DB() (*ent.Client, error) {
	if d.cfg == nil {
		return d.db, nil
	}
	d.dbOnce.Do(func() {
		dc := d.cfg.GetDatabase()
		db, err := ent.Open(dc.GetDriver(), dc.GetSource())
		if err != nil {
			d.dbErr = err
			return
		}
		if dc.GetDebug() {
			db = db.Debug()
		}
		// Auto migration is a convenience for local development. In production,
		// apply schema changes as a separate reviewed step instead.
		if dc.GetAutoMigrate() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := db.Schema.Create(ctx); err != nil {
				_ = db.Close()
				d.dbErr = err
				return
			}
		}
		d.db = db
	})
	return d.db, d.dbErr
}
