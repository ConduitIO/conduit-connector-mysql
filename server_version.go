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
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	"github.com/jmoiron/sqlx"
)

// minMySQLVersion is the oldest MySQL server the source runs against: 8.0.1.
// Position anchors (#266) rest on the immediate commit timestamp that MySQL writes
// in the GTID event of every transaction, in microseconds, from 8.0.1 on, also
// with gtid_mode=OFF (as an anonymous GTID event). MySQL 5.7 does not write it, is
// end of life, and was left without the check rather than with a weaker one: a
// restore of a backup older than the position could then skip events silently.
const minMySQLVersion = "8.0.1"

// readServerVersion reads the server's version string. A variable so a test can
// stand in for a server this suite cannot start.
var readServerVersion = func(ctx context.Context, db *sqlx.DB) (string, error) {
	var v string
	if err := db.QueryRowxContext(ctx, "SELECT VERSION()").Scan(&v); err != nil {
		return "", fmt.Errorf("failed to read the server version: %w", err)
	}
	return v, nil
}

var versionRe = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)`)

// checkServerVersion refuses a MySQL server older than 8.0.1, or one whose version
// cannot be read. MariaDB (a version string that names it) is not a MySQL version
// and is handled by requireServerIdentity: it has no @@server_uuid.
//
// Invariant 3: below the minimum the source cannot verify what a restored server
// holds at a saved offset, and it does not run without the check.
//
// guard: server-version-minimum tests=TestCheckServerVersion|TestSource_Open_RefusesOldServer
func checkServerVersion(version string) error {
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return nil
	}
	m := versionRe.FindStringSubmatch(version)
	if m == nil {
		return newError(ErrServerVersionUnsupported, CodeServerVersionUnsupported, "dsn",
			"point the DSN at a MySQL server of version "+minMySQLVersion+" or later",
			"the server reports the version %q, which is not a MySQL version the source can recognise", version)
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	if major > 8 || (major == 8 && (minor > 0 || patch >= 1)) {
		return nil
	}
	return newError(ErrServerVersionUnsupported, CodeServerVersionUnsupported, "dsn",
		"use MySQL "+minMySQLVersion+" or later (8.0.1+, including 8.4); MySQL 5.7 is end of life and does not write the commit "+
			"timestamp the source checks positions with",
		"the server is MySQL %s; the minimum is %s", version, minMySQLVersion)
}

// requireServerIdentity refuses a server that has no @@server_uuid (MariaDB) unless
// cdc.allowUnverifiedServer is set, whether or not there is a saved position. The
// source cannot bind a position to such a server, so it cannot tell a restored or
// replaced server from the one the position was read from.
//
// guard: server-identity-required tests=TestRequireServerIdentity
func requireServerIdentity(uuidErr error, allowUnverified bool) error {
	if uuidErr == nil || !isNoServerUUID(uuidErr) || allowUnverified {
		return nil
	}
	return newError(ErrServerIdentityUnavailable, CodeServerIdentityUnavailable, "cdc.allowUnverifiedServer",
		"the source has no native check for this server yet (ConduitIO/conduit-connector-mysql#269). Set "+
			"cdc.allowUnverifiedServer=true only if you accept that, if the server is restored from a backup older than the "+
			"saved position or replaced under the same name, events can be skipped silently, with no error",
		"the server has no @@server_uuid (MariaDB), so a position cannot be bound to it")
}

func isNoServerUUID(err error) bool { return errors.Is(err, common.ErrNoServerUUID) }
