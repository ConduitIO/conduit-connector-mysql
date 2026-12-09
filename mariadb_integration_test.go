// Copyright © 2026 Meroxa, Inc.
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

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/matryer/is"
)

// mariaDBDSN is a MariaDB server, from MARIADB_TEST_DSN. The test skips without
// it; the compat job (.github/workflows/compat.yml) sets it and fails when the
// test did not run.
func mariaDBDSN(t *testing.T) string {
	t.Helper()
	v := os.Getenv("MARIADB_TEST_DSN")
	if v == "" {
		t.Skip("MARIADB_TEST_DSN is not set")
	}
	return v
}

// TestSource_Open_RefusesMariaDB proves that a real MariaDB server is refused
// with a coded error, and not served without the identity check.
//
// MariaDB has no @@server_uuid, so the source cannot bind a saved position to the
// server it was read from (ConduitIO/conduit-connector-mysql#269). Without
// cdc.allowUnverifiedServer the source stops at Open with
// mysql.server.identity_unavailable, whether or not there is a position.
// MariaDB is therefore listed as unsupported in the README's compatible systems
// table, and the table must not say otherwise while this is the behaviour.
func TestSource_Open_RefusesMariaDB(t *testing.T) {
	dsn := mariaDBDSN(t)
	ctx := testutils.TestContext(t)
	is := is.New(t)

	db, err := sql.Open("mysql", dsn)
	is.NoErr(err)
	t.Cleanup(func() { _ = db.Close() })

	var version string
	is.NoErr(db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version))
	is.True(strings.Contains(strings.ToLower(version), "mariadb")) // the DSN must name a MariaDB server

	const table = "compat_mariadb_refusal"
	_, err = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table)
	is.NoErr(err)
	_, err = db.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, val VARCHAR(32))")
	is.NoErr(err)
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+table) })

	// No position: the first start is refused as well.
	src, err := openOn(ctx, is, dsn, map[string]string{"tables": table}, nil)
	if err == nil {
		teardownForCleanup(src)
	}
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodeServerIdentityUnavailable)
	is.True(errors.Is(err, ErrServerIdentityUnavailable))
}
