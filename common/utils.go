// Copyright © 2024 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package common

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"

	"github.com/conduitio/conduit-commons/dialer"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/rs/zerolog"
)

type CanalConfig struct {
	*mysql.Config
	Tables         []string
	DisableLogging bool
}

func NewCanal(ctx context.Context, config CanalConfig) (*canal.Canal, error) {
	cfg := buildCanalConfig(config)

	// Host dialer: the binlog syncer and canal's metadata connections (SHOW,
	// table schema, master position) dial through it, including reconnects.
	if dial, ok := dialer.FromContext(ctx); ok {
		cfg.Dialer = client.Dialer(dial)
	}

	if config.DisableLogging {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	} else {
		zerologLogger := sdk.Logger(ctx)
		cfg.Logger = slog.New(&zerologHandler{logger: zerologLogger})
	}

	c, err := canal.NewCanal(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create mysql canal: %w", err)
	}

	return c, nil
}

// buildCanalConfig returns the canal configuration derived from the connector's
// settings. The binlog syncer and canal's metadata connections inherit the DSN's
// TLS configuration (config.TLS), so a `tls=` parameter encrypts the replication
// connection too, not only the sqlx pool: canal would otherwise stream the binlog
// in plaintext while the snapshot and destination used TLS.
func buildCanalConfig(config CanalConfig) *canal.Config {
	cfg := canal.NewDefaultConfig()
	cfg.Addr = config.Addr
	cfg.User = config.User
	cfg.Password = config.Passwd
	cfg.TLSConfig = config.TLS
	cfg.IncludeTableRegex = config.Tables

	// Disable dumping
	cfg.Dump.ExecutionPath = ""
	cfg.ParseTime = true
	// UseDecimal stays off. Without it go-mysql delivers a DECIMAL column as its
	// exact text, with the column's scale, which is what strict mode carries. With
	// it the JSON decoder turns a JSON DECIMAL into a decimal.Decimal too, and the
	// JSON column's text changes in CDC ("1.50" becomes "1.5"), in legacy mode
	// included: a silent change of data (review of #265).

	// Invariant 3: a dropped binlog stream ends RunFrom with an error instead of
	// being reconnected inside go-mysql. The syncer's own reconnect resumes at the
	// last file and offset on whatever the address reaches now, and canal skips the
	// rotate event of a reconnect to the same file name, so no connector hook sees
	// the new connection (found in the review of #262: after a failover, a row of
	// the new server was delivered under the old server's server_uuid and a row only
	// the new server had was lost). The source stops; the restart goes through
	// Open's checks (server UUID, GTID set, position) before it reads again.
	cfg.DisableRetrySync = true
	return cfg
}

type zerologHandler struct {
	logger *zerolog.Logger
}

func (h *zerologHandler) Enabled(_ context.Context, _ slog.Level) bool {
	return true
}

func (h *zerologHandler) Handle(_ context.Context, r slog.Record) error {
	event := h.logger.With()

	r.Attrs(func(a slog.Attr) bool {
		event = event.Interface(a.Key, a.Value.Any())
		return true
	})

	logger := event.Logger()
	switch r.Level {
	case slog.LevelDebug:
		logger.Debug().Msg(r.Message)
	case slog.LevelInfo:
		logger.Info().Msg(r.Message)
	case slog.LevelWarn:
		logger.Warn().Msg(r.Message)
	case slog.LevelError:
		logger.Error().Msg(r.Message)
	}

	return nil
}

func (h *zerologHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	event := h.logger.With()
	for _, a := range attrs {
		event = event.Interface(a.Key, a.Value.Any())
	}
	logger := event.Logger()
	return &zerologHandler{logger: &logger}
}

func (h *zerologHandler) WithGroup(name string) slog.Handler {
	logger := h.logger.With().Str("group", name).Logger()
	return &zerologHandler{logger: &logger}
}

const ServerIDKey = "mysql.serverID"

func GetServerID(ctx context.Context, db *sqlx.DB) (string, error) {
	var serverIDRow struct {
		ServerID uint64 `db:"server_id"`
	}

	row := db.QueryRowxContext(ctx, "SELECT @@server_id as server_id")
	if err := row.StructScan(&serverIDRow); err != nil {
		return "", fmt.Errorf("failed to scan server id: %w", err)
	}

	serverID := strconv.FormatUint(serverIDRow.ServerID, 10)

	return serverID, nil
}

// ErrNoServerUUID means the server has no @@server_uuid (MariaDB), so it
// cannot be told apart from another server by identity.
var ErrNoServerUUID = errors.New("server has no @@server_uuid")

// GetServerUUID returns @@server_uuid, the identity a CDC position is bound to.
// It returns ErrNoServerUUID when the server does not have the variable
// (MySQL error 1193, unknown system variable).
func GetServerUUID(ctx context.Context, db *sqlx.DB) (string, error) {
	var uuid string
	if err := db.QueryRowxContext(ctx, "SELECT @@server_uuid").Scan(&uuid); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1193 {
			return "", ErrNoServerUUID
		}
		return "", fmt.Errorf("failed to read @@server_uuid: %w", err)
	}
	if uuid == "" {
		return "", ErrNoServerUUID
	}
	return uuid, nil
}

// GTIDMode returns @@gtid_mode ("ON", "OFF", ...), or "" for a server that has
// none (MariaDB, unknown system variable 1193).
func GTIDMode(ctx context.Context, db *sqlx.DB) (string, error) {
	var mode string
	if err := db.QueryRowxContext(ctx, "SELECT @@gtid_mode").Scan(&mode); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1193 {
			return "", nil
		}
		return "", fmt.Errorf("failed to read @@gtid_mode: %w", err)
	}
	return mode, nil
}

// GTIDExecuted returns @@GLOBAL.gtid_executed, whitespace removed.
func GTIDExecuted(ctx context.Context, db *sqlx.DB) (string, error) {
	var set string
	if err := db.QueryRowxContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&set); err != nil {
		return "", fmt.Errorf("failed to read @@gtid_executed: %w", err)
	}
	return strings.Join(strings.Fields(set), ""), nil
}

// GTIDSubset reports whether every GTID in set is in the server's
// @@gtid_executed, as the server itself evaluates GTID_SUBSET.
func GTIDSubset(ctx context.Context, db *sqlx.DB, set string) (bool, error) {
	var ok bool
	if err := db.QueryRowxContext(ctx, "SELECT GTID_SUBSET(?, @@GLOBAL.gtid_executed)", set).Scan(&ok); err != nil {
		return false, fmt.Errorf("failed to evaluate GTID_SUBSET: %w", err)
	}
	return ok, nil
}

// FreshServerUUID reads @@server_uuid over a connection opened for this one
// query, never over a pooled one. A pooled connection stays open to whatever
// answered when it was dialled, so after a DNS or VIP failover it keeps naming
// the old server while a new connection reaches the new one. The connection is
// dialled the way every other connection of the connector is (host dialer
// included) and closed before returning.
func FreshServerUUID(ctx context.Context, cfg *mysql.Config) (string, error) {
	db, err := OpenConfig(ctx, cfg)
	if err != nil {
		return "", err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)

	return GetServerUUID(ctx, db)
}

// PrimaryKeys contains all possible primary keys that a table can have. The
// order is important, so that we can properly build ORDER BY clauses.
type PrimaryKeys []string

// TableKeys maps table names to their primary keys.
type TableKeys map[string]PrimaryKeys

func (t TableKeys) GetTables() []string {
	names := make([]string, 0, len(t))
	for name := range t {
		names = append(names, name)
	}
	return names
}

// keyQuerier allows us to select primary keys from both a sqlx.DB and an sqlx.Tx transaction.
type keyQuerier interface {
	Select(dest any, query string, args ...any) error
}

func GetPrimaryKeys(db keyQuerier, database, table string) (PrimaryKeys, error) {
	var primaryKeys []struct {
		ColumnName string `db:"COLUMN_NAME"`
	}

	err := db.Select(&primaryKeys, `
		SELECT COLUMN_NAME
		FROM information_schema.key_column_usage
		WHERE constraint_name = 'PRIMARY'
			AND table_schema = ?
			AND table_name = ?
		ORDER BY ORDINAL_POSITION
	`, database, table)
	if err != nil {
		return nil, fmt.Errorf("failed to get primary key(s) from table %s: %w", table, err)
	}

	keys := make(PrimaryKeys, 0, len(primaryKeys))
	for _, pk := range primaryKeys {
		keys = append(keys, pk.ColumnName)
	}

	return keys, nil
}
