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
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/jmoiron/sqlx"
	"github.com/matryer/is"
)

func TestCheckServerVersion(t *testing.T) {
	for version, wantErr := range map[string]bool{
		"5.6.51":                  true,
		"5.7.44":                  true,
		"5.7.44-log":              true,
		"5.7.44-48-log":           true, // Percona Server 5.7
		"8.0.0":                   true,
		"8.0.0-dmr-log":           true,
		"8.0.1":                   false,
		"8.0.39":                  false,
		"8.0.39-0ubuntu0.22.04.1": false,
		"8.4.11":                  false,
		"9.1.0":                   false,
		"10.11.6-MariaDB":         false, // not a MySQL version: requireServerIdentity handles it
		"5.5.5-10.11.6-MariaDB":   false, // the replication-compatibility prefix MariaDB sends
		"":                        true,
		"garbage":                 true,
	} {
		t.Run(version, func(t *testing.T) {
			is := is.New(t)
			err := checkServerVersion(version)
			if !wantErr {
				is.NoErr(err)
				return
			}
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, CodeServerVersionUnsupported)
			is.True(strings.Contains(coded.Fix, "8.0.1")) // names the minimum
			is.True(coded.Fix != "" && coded.ConfigPath != "")
		})
	}
}

func TestRequireServerIdentity(t *testing.T) {
	is := is.New(t)
	is.NoErr(requireServerIdentity(nil, false))                              // MySQL: has a UUID
	is.NoErr(requireServerIdentity(errors.New("connection refused"), false)) // another failure is handled where the UUID is read
	is.NoErr(requireServerIdentity(common.ErrNoServerUUID, true))            // the opt-in

	err := requireServerIdentity(common.ErrNoServerUUID, false) // MariaDB, by default
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodeServerIdentityUnavailable)
	is.True(strings.Contains(coded.Fix, "skipped silently")) // says plainly what the opt-in risks
	is.True(strings.Contains(coded.Fix, "#269"))
}

// A MySQL older than 8.0.1 is refused at Open, with or without the opt-in, before
// anything is read. The server is the test server with its version stubbed: a 5.7
// server cannot be started on every machine this suite runs on.
func TestSource_Open_RefusesOldServer(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	old := readServerVersion
	readServerVersion = func(context.Context, *sqlx.DB) (string, error) { return "5.7.44-log", nil }
	t.Cleanup(func() { readServerVersion = old })

	for _, allow := range []string{"false", "true"} {
		_, err := openSource(ctx, is, map[string]string{"tables": "anything", "cdc.allowUnverifiedServer": allow}, nil)
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodeServerVersionUnsupported)
		is.True(strings.Contains(coded.Message, "5.7.44"))
	}
}

// MariaDB, against a real server (MYSQL_TEST_DSN_MARIADB): refused at every Open
// unless cdc.allowUnverifiedServer is set, saved position or not.
func TestSource_Open_MariaDBIsRefusedByDefault(t *testing.T) {
	dsn := os.Getenv("MYSQL_TEST_DSN_MARIADB")
	if dsn == "" {
		t.Skip("MYSQL_TEST_DSN_MARIADB is not set (a MariaDB server)")
	}
	onServer(dsn, func() {
		ctx := testutils.TestContext(t)
		is := is.New(t)
		db := testutils.NewDB(t)
		testutils.CreateTables(is, db, &crashRow{})
		table := testutils.TableName(is, db, &crashRow{})
		t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

		var version string
		is.NoErr(db.Raw("SELECT VERSION()").Scan(&version).Error)
		is.True(strings.Contains(strings.ToLower(version), "mariadb"))

		_, err := openOn(ctx, is, dsn, map[string]string{"tables": table}, nil)
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodeServerIdentityUnavailable)

		// With the opt-in the check no longer stands in the way (whatever else MariaDB
		// does is not this test's business).
		src, err := openOn(ctx, is, dsn, map[string]string{"tables": table, "cdc.allowUnverifiedServer": "true"}, nil)
		if err == nil {
			teardownForCleanup(src)
		} else if errors.As(err, &coded) {
			is.True(coded.Code != CodeServerIdentityUnavailable)
		}
	})
}
