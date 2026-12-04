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
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/matryer/is"
)

// typesModes are the configurations the matrix runs under: the settings, and what
// they resolve to.
var typesModes = []struct {
	name string
	cfg  map[string]string
}{
	{"strict/string/long", map[string]string{"types.mode": "strict"}},
	{"strict/double/long", map[string]string{"types.mode": "strict", "types.decimal": "double"}},
	{"strict/string/string", map[string]string{"types.mode": "strict", "types.bigintUnsigned": "string"}},
	{"legacy", map[string]string{"types.mode": "legacy"}},
}

func withCfg(base, extra map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// openSourceDSN is openSource on another DSN.
func openSourceDSN(ctx context.Context, is *is.I, dsn string, cfg map[string]string, pos opencdc.Position) (*Source, error) {
	source := &Source{}
	cfg["dsn"] = dsn
	cfg["cdc.disableLogs"] = "true"
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams))
	return source, source.Open(ctx, pos)
}

// collect reads and acks until the source has been quiet for a while, and returns
// what it read together with the first error other than the quiet timeout.
func collect(ctx context.Context, is *is.I, source *Source) ([]opencdc.Record, error) {
	var all []opencdc.Record
	for {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		recs, err := source.ReadN(readCtx, 10)
		cancel()
		for _, r := range recs {
			is.NoErr(source.Ack(ctx, r.Position))
			all = append(all, r)
		}
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return all, nil
			}
			return all, err
		}
		if len(recs) == 0 {
			return all, nil
		}
	}
}

func afterOf(rec opencdc.Record) opencdc.StructuredData {
	return rec.Payload.After.(opencdc.StructuredData)
}

// TestSource_DecimalRoundTrip: DECIMAL(65,30), negative, trailing zeros, 0.00 and
// the reproduction row of #191, under every decimal mode, in the snapshot and in
// CDC. Strict string is the exact text, double and legacy are the nearest float.
func TestSource_DecimalRoundTrip(t *testing.T) {
	values := []string{
		"12345678901234567890.1234567891", // the reproduction row of #191, as DECIMAL(30,10)
		"-0.0000000001",
		"1.50",
		"0.00",
		"-123456.70",
	}
	const table = "dec_roundtrip"
	for _, mode := range typesModes {
		if strings.HasSuffix(mode.name, "/string") && mode.name != "strict/string/string" {
			continue
		}
		t.Run(mode.name, func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)
			is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
			is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, d30 DECIMAL(30,10) NOT NULL, d2 DECIMAL(10,2) NOT NULL, " +
				"d65 DECIMAL(65,30) NOT NULL)").Error)
			t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

			ins := func(id int, v string) {
				is.NoErr(db.Exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, %s, %s, %s)", table, id, v, "1.50", v)).Error)
			}
			ins(1, values[0]) // snapshot
			ins(2, values[1])

			source := testSourceOpen(ctx, is, withCfg(mode.cfg, map[string]string{"tables": "^" + table + "$"}), nil)
			t.Cleanup(func() { teardownForCleanup(source) })
			ins(3, values[2]) // CDC
			ins(4, values[3])
			ins(5, values[4])

			recs, err := collect(ctx, is, source)
			is.NoErr(err)
			is.Equal(len(recs), 5)

			stringMode := mode.name == "strict/string/long" || mode.name == "strict/string/string"
			for _, r := range recs {
				p := afterOf(r)
				id := int(p["id"].(int32))
				got := p["d30"]
				want := values[id-1]
				if stringMode {
					// the exact digits, at the column's scale, in the snapshot and in CDC
					is.Equal(got, padScale(want, 10))
					is.Equal(p["d65"], padScale(want, 30))
					is.Equal(p["d2"], "1.50")
					continue
				}
				f, perr := strconv.ParseFloat(want, 64)
				is.NoErr(perr)
				is.Equal(got, f)
			}
		})
	}
}

// padScale is a decimal text at the given scale, as MySQL prints it.
func padScale(v string, scale int) string {
	whole, frac, _ := strings.Cut(v, ".")
	for len(frac) < scale {
		frac += "0"
	}
	if scale == 0 {
		return whole
	}
	return whole + "." + frac
}

// TestSource_UnsignedMatrix: BIGINT UNSIGNED at 0, 2^63-1, 2^63 and 2^64-1 in each
// mode and both paths. A value above 2^63-1 halts under long in strict and in
// legacy, and the snapshot no longer returns 3474867090068222261; string carries
// every value.
func TestSource_UnsignedMatrix(t *testing.T) {
	values := []struct {
		text string
		over bool
	}{
		{"0", false},
		{"9223372036854775807", false},
		{"9223372036854775808", true},
		{"18446744073709551615", true},
	}
	const table = "unsigned_matrix"
	for _, mode := range typesModes {
		for _, path := range []string{"snapshot", "cdc"} {
			for _, v := range values {
				t.Run(mode.name+"/"+path+"/"+v.text, func(t *testing.T) {
					ctx := testutils.TestContext(t)
					is := is.New(t)
					db := testutils.NewDB(t)
					is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
					is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, u BIGINT UNSIGNED NOT NULL)").Error)
					t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
					insert := func() { is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1, " + v.text + ")").Error) }

					if path == "snapshot" {
						insert()
					}
					source := testSourceOpen(ctx, is, withCfg(mode.cfg, map[string]string{"tables": "^" + table + "$"}), nil)
					t.Cleanup(func() { teardownForCleanup(source) })
					if path == "cdc" {
						insert()
					}
					recs, err := collect(ctx, is, source)

					halts := v.over && !strings.HasSuffix(mode.name, "/string")
					if halts {
						var coded *Error
						is.True(errors.As(err, &coded))
						is.True(strings.HasPrefix(coded.Code, "mysql.types.unsigned_overflow"))
						is.Equal(len(recs), 0) // nothing wrong was emitted
						return
					}
					is.NoErr(err)
					is.Equal(len(recs), 1)
					got := afterOf(recs[0])["u"]
					if strings.HasSuffix(mode.name, "/string") {
						is.Equal(got, v.text)
						return
					}
					want, perr := strconv.ParseInt(v.text, 10, 64)
					is.NoErr(perr)
					is.Equal(got, want)
				})
			}
		}
	}
}

// TestSnapshotResume_UnsignedKeysAbove2Pow63 is the resume predicate pin: a
// BIGINT UNSIGNED key resumed at every point from 1 to 2^64-1 returns the rows
// above 2^63-1 (it fails against CAST(? AS UNSIGNED) over a prepared string, which
// loses them) with the key bound typed, with prepared statements and with
// interpolateParams=true.
func TestSnapshotResume_UnsignedKeysAbove2Pow63(t *testing.T) {
	keys := []string{"1", "9007199254740993", "9223372036854775807", "9223372036854775808", "9223372036854775809", "18446744073709551614", "18446744073709551615"}
	resumeMatrix(t, "unsigned_key", "BIGINT UNSIGNED", keys, map[string]string{"types.mode": "strict", "types.bigintUnsigned": "string"})
}

// TestSnapshotResume_ExactKeysByMode: DECIMAL(10,2) with negative keys, DECIMAL(30,10)
// keys that differ only below double precision, and BIGINT keys above 2^53, resumed
// at every chunk boundary in strict and in legacy, with prepared statements and
// with interpolateParams=true.
func TestSnapshotResume_ExactKeysByMode(t *testing.T) {
	sets := []struct {
		name, typ string
		keys      []string
	}{
		{"decimal_neg", "DECIMAL(10,2)", []string{"-300.00", "-200.00", "-100.00", "-50.00", "-1.00", "5.00"}},
		{"decimal_30_10", "DECIMAL(30,10)", []string{"-12345678901234567890.1234567891", "0.0000000001", "12345678901234567890.1234567891", "12345678901234567890.1234567892", "12345678901234567890.1234567893"}},
		{"bigint_2pow53", "BIGINT", []string{"-9007199254740995", "1", "9007199254740993", "9007199254740996", "9007199254740997", "9223372036854775807"}},
	}
	for _, set := range sets {
		for _, mode := range []map[string]string{{"types.mode": "strict"}, {"types.mode": "legacy"}} {
			resumeMatrix(t, set.name+"_"+mode["types.mode"], set.typ, set.keys, mode)
		}
	}
}

// resumeMatrix kills a snapshot after every key and resumes: exactly the
// remaining keys come, in order, once.
func resumeMatrix(t *testing.T, name, sqlType string, keys []string, mode map[string]string) {
	t.Helper()
	for _, interpolate := range []bool{false, true} {
		t.Run(fmt.Sprintf("%s/interpolate=%v", name, interpolate), func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)
			table := "rm_" + name
			is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
			is.NoErr(db.Exec(fmt.Sprintf("CREATE TABLE %s (k %s NOT NULL PRIMARY KEY, v INT NOT NULL)", table, sqlType)).Error)
			t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
			for i, k := range keys {
				is.NoErr(db.Exec(fmt.Sprintf("INSERT INTO %s VALUES (%s, %d)", table, k, i+1)).Error)
			}
			dsn := testutils.DSN
			if interpolate {
				sep := "?"
				if strings.Contains(dsn, "?") {
					sep = "&"
				}
				dsn += sep + "interpolateParams=true"
			}
			cfg := func() map[string]string {
				return withCfg(mode, map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"})
			}

			for k := 1; k < len(keys); k++ {
				runCtx, cancel := context.WithCancel(ctx)
				source, err := openSourceDSN(runCtx, is, dsn, cfg(), nil)
				is.NoErr(err)
				var pos opencdc.Position
				for i := 1; i <= k; i++ {
					recs := readOne(ctx, is, source)
					is.Equal(payloadInt(recs[0]), int64(i))
					is.NoErr(source.Ack(ctx, recs[0].Position))
					pos = recs[0].Position
				}
				killSource(cancel, source)

				restartCtx, restartCancel := context.WithCancel(ctx)
				source2, err := openSourceDSN(restartCtx, is, dsn, cfg(), pos)
				is.NoErr(err)
				for want := k + 1; want <= len(keys); want++ {
					recs := readOne(ctx, is, source2)
					is.Equal(payloadInt(recs[0]), int64(want)) // no row skipped or repeated
					is.NoErr(source2.Ack(ctx, recs[0].Position))
				}
				killSource(restartCancel, source2)
			}
		})
	}
}

// TestSource_TypesSnapshotCDCParity: a row snapshotted and then updated through CDC
// has the same Go type in every column in both paths, in strict mode.
func TestSource_TypesSnapshotCDCParity(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	const table = "parity_types"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, c_tiny TINYINT, c_int INT, c_uint INT UNSIGNED, c_big BIGINT, " +
		"c_ubig BIGINT UNSIGNED, c_dec DECIMAL(12,3), c_float FLOAT, c_double DOUBLE, c_char CHAR(4), c_vc VARCHAR(20), c_text TEXT, " +
		"c_blob BLOB, c_bin VARBINARY(8), c_bit BIT(8), c_date DATE, c_dt DATETIME, c_ts TIMESTAMP NULL, c_year YEAR, " +
		"c_enum ENUM('a','b'), c_set SET('x','y'), c_json JSON)").Error)
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
	row := "(1, 5, 70000, 4000000000, 9000000000, 12, 1234.500, 1.5, 2.25, 'ab', 'hello', 'text', 'blob', 'bin', b'00000101', " +
		"'2024-02-29', '2024-02-29 12:30:45', '2024-02-29 12:30:45', 2024, 'b', 'x,y', '{\"a\":1}')"
	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES " + row).Error)

	source := testSourceOpen(ctx, is, map[string]string{"tables": "^" + table + "$", "types.mode": "strict"}, nil)
	t.Cleanup(func() { teardownForCleanup(source) })
	is.NoErr(db.Exec("UPDATE " + table + " SET c_vc = 'changed' WHERE id = 1").Error)

	recs, err := collect(ctx, is, source)
	is.NoErr(err)
	var snap, upd *opencdc.Record
	for i := range recs {
		switch recs[i].Operation { //nolint:exhaustive // only these two matter
		case opencdc.OperationSnapshot:
			snap = &recs[i]
		case opencdc.OperationUpdate:
			upd = &recs[i]
		}
	}
	if snap == nil || upd == nil {
		t.Fatal("expected a snapshot record and an update record")
	}
	s, u := afterOf(*snap), afterOf(*upd)
	for col, sv := range s {
		if fmt.Sprintf("%T", sv) != fmt.Sprintf("%T", u[col]) {
			t.Errorf("column %s: snapshot %T (%v), cdc %T (%v)", col, sv, sv, u[col], u[col])
		}
	}
	is.Equal(s["c_enum"], "b") // a binlog row carries the index and the mask; both paths deliver the text
	is.Equal(u["c_enum"], "b")
	is.Equal(s["c_set"], "x,y")
	is.Equal(u["c_set"], "x,y")
	is.Equal(s["c_dec"], "1234.500")
	is.Equal(u["c_dec"], "1234.500")
	is.Equal(s["c_ubig"], int64(12))
	is.True(math.Abs(float64(s["c_float"].(float32))-1.5) < 1e-6)
}

// The registered schema text: strict keeps field defaults and the mysql.type
// property, the same table registers one version across repeated CDC events, and
// legacy keeps the canonical text (no defaults, no properties).
func TestSource_TypesSchemaRegistration(t *testing.T) {
	const table = "reg_types"
	for _, strict := range []bool{true, false} {
		name := "legacy"
		if strict {
			name = "strict"
		}
		t.Run(name, func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)
			is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
			is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, n INT NULL, d DECIMAL(10,2) NOT NULL)").Error)
			t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

			cfg := map[string]string{"tables": "^" + table + "$", "snapshot.enabled": "false"}
			if strict {
				cfg["types.mode"] = "strict"
			}
			source := testSourceOpen(ctx, is, cfg, nil)
			t.Cleanup(func() { teardownForCleanup(source) })
			for i := 1; i <= 3; i++ {
				is.NoErr(db.Exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, NULL, 1.50)", table, i)).Error)
			}
			recs, err := collect(ctx, is, source)
			is.NoErr(err)
			is.Equal(len(recs), 3)

			var versions []int
			for _, r := range recs {
				v, err := r.Metadata.GetPayloadSchemaVersion()
				is.NoErr(err)
				versions = append(versions, v)
			}
			is.Equal(versions[0], versions[1]) // one schema version across repeated CDC events
			is.Equal(versions[1], versions[2])

			subject, err := recs[0].Metadata.GetPayloadSchemaSubject()
			is.NoErr(err)
			s, err := schemaGet(ctx, subject, versions[0])
			is.NoErr(err)
			text := string(s)
			if strict {
				is.True(strings.Contains(text, `"default":null`))
				is.True(strings.Contains(text, `"mysql.type":"decimal(10,2)"`))
				is.True(strings.Contains(text, `["null","int"]`))
				return
			}
			is.True(!strings.Contains(text, "default"))
			is.True(!strings.Contains(text, "mysql.type"))
			is.True(!strings.Contains(text, "null"))
		})
	}
}

func schemaGet(ctx context.Context, subject string, version int) ([]byte, error) {
	s, err := schema.Get(ctx, subject, version)
	if err != nil {
		return nil, fmt.Errorf("get schema: %w", err)
	}
	return s.Bytes, nil
}

// The key of a BIGINT UNSIGNED column is bound typed, as a uint64.
func TestBindKeyValue_UnsignedIsTyped(t *testing.T) {
	is := is.New(t)
	for _, in := range []any{[]byte("18446744073709551615"), "18446744073709551615"} {
		got, err := bindKeyValue(true, in)
		is.NoErr(err)
		is.Equal(got, uint64(math.MaxUint64))
	}
	got, err := bindKeyValue(true, int64(7))
	is.NoErr(err)
	is.Equal(got, int64(7))
	got, err = bindKeyValue(false, []byte("12"))
	is.NoErr(err)
	is.Equal(got, []byte("12")) // other columns are untouched
	_, err = bindKeyValue(true, []byte("12abc"))
	is.True(err != nil)
}

// The resume predicate pin: MySQL evaluates CAST(? AS UNSIGNED) over a prepared
// string as a signed 64-bit value (observed in the design's spike on 8.0.39), which
// loses every row above 2^63-1. The worker binds the key typed instead; this test
// shows the cast form losing rows and the typed form not, so a change in either
// shows up here.
func TestSnapshotResume_UnsignedCastLosesRows(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	const table = "rm_unsigned_cast"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	is.NoErr(db.Exec("CREATE TABLE " + table + " (k BIGINT UNSIGNED NOT NULL PRIMARY KEY)").Error)
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1), (9223372036854775807), (9223372036854775808), (18446744073709551614), (18446744073709551615)").Error)

	count := func(query string, args ...any) int {
		var n int
		is.NoErr(db.SqlxDB.GetContext(ctx, &n, query, args...))
		return n
	}
	const last, end = "9223372036854775807", "18446744073709551615"
	// rows after the last acked key
	cast := count("SELECT COUNT(*) FROM "+table+" WHERE k > CAST(? AS UNSIGNED) AND k <= CAST(? AS UNSIGNED)", last, end)
	typed := count("SELECT COUNT(*) FROM "+table+" WHERE k > ? AND k <= ?", uint64(math.MaxInt64), uint64(math.MaxUint64))
	is.Equal(typed, 3)
	is.True(cast < typed) // the cast form loses the rows above 2^63-1
}
