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
	"testing"

	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	cavro "github.com/conduitio/conduit-commons/schema/avro"
	"github.com/iskorotkov/avro/v2"
	"github.com/matryer/is"
)

const fidelityTable = "types_fidelity"

// bigDecimal has 30 significant digits, which a float64 cannot hold (about 15).
const bigDecimal = "12345678901234567890.1234567891"

func createFidelityTable(is *is.I, db testutils.DB) {
	is.Helper()
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + fidelityTable).Error)
	is.NoErr(db.Exec("CREATE TABLE " + fidelityTable +
		" (id INT PRIMARY KEY, n INT NULL, s VARCHAR(5) NULL, d DECIMAL(30,10) NULL, " +
		"b BIT(8) NULL, nn INT NOT NULL DEFAULT 0, dn DECIMAL(10,2) NOT NULL DEFAULT 0)").Error)
}

// Regression for #191. A SQL NULL arrived as the zero value of the column's type
// (0, ""), indistinguishable from a real 0, and a DECIMAL arrived as a float64
// with about 15 significant digits. Snapshot and CDC must both carry NULL as nil
// and DECIMAL as its exact digits.
func TestSource_NullsAndDecimals(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	createFidelityTable(is, db)
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + fidelityTable) })

	is.NoErr(db.Exec("INSERT INTO " + fidelityTable + " (id, n, s, d, b) VALUES (1, NULL, NULL, " + bigDecimal + ", NULL)").Error)
	// Real zero values next to the NULLs: they must stay distinct.
	is.NoErr(db.Exec("INSERT INTO " + fidelityTable + " (id, n, s, d, b, nn, dn) VALUES (2, 0, '', 0, b'00000000', 7, 1.50)").Error)

	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, map[string]string{"tables": "^" + fidelityTable + "$", "types.mode": "strict"}, nil)
	t.Cleanup(func() { teardownForCleanup(source) })

	// CDC rows: an insert with NULLs and the big decimal, and an update that sets them.
	is.NoErr(db.Exec("INSERT INTO " + fidelityTable + " (id, n, s, d, b) VALUES (3, NULL, NULL, " + bigDecimal + ", NULL)").Error)
	is.NoErr(db.Exec("UPDATE " + fidelityTable + " SET d = NULL, n = NULL WHERE id = 2").Error)

	byOp := map[string][]opencdc.Record{}
	for _, rec := range drainRecords(ctx, is, source) {
		byOp[rec.Operation.String()] = append(byOp[rec.Operation.String()], rec)
	}
	cancel()

	payload := func(rec opencdc.Record) opencdc.StructuredData { return rec.Payload.After.(opencdc.StructuredData) }
	byID := func(recs []opencdc.Record, id int64) opencdc.StructuredData {
		for _, r := range recs {
			if k, ok := r.Key.(opencdc.StructuredData)["id"]; ok && (k == id || k == int32(id)) {
				return payload(r)
			}
		}
		is.Fail() // record not found
		return nil
	}

	t.Run("snapshot", func(t *testing.T) {
		is := is.New(t)
		p := byID(byOp["snapshot"], 1)
		is.Equal(p["n"], nil)
		is.Equal(p["s"], nil)
		is.Equal(p["b"], nil)
		is.Equal(p["d"], bigDecimal)

		z := byID(byOp["snapshot"], 2)
		is.Equal(z["n"], int32(0)) // a real zero is still a zero
		is.Equal(z["s"], "")
		is.Equal(z["d"], "0.0000000000") // the column's scale
		is.Equal(z["dn"], "1.50")
		is.Equal(z["nn"], int32(7))
	})

	t.Run("cdc insert", func(t *testing.T) {
		is := is.New(t)
		p := byID(byOp["create"], 3)
		is.Equal(p["n"], nil)
		is.Equal(p["s"], nil)
		is.Equal(p["b"], nil)
		is.Equal(p["d"], bigDecimal) // same text as the snapshot's
		is.Equal(p["dn"], "0.00")
	})

	t.Run("cdc update", func(t *testing.T) {
		is := is.New(t)
		is.Equal(len(byOp["update"]), 1)
		u := byOp["update"][0]
		after := payload(u)
		is.Equal(after["d"], nil)
		is.Equal(after["n"], nil)
		before := u.Payload.Before.(opencdc.StructuredData)
		is.Equal(before["d"], "0.0000000000")
		is.Equal(before["n"], int32(0))
	})
}

// A DECIMAL that arrives as a float, which a compressed transaction does until
// ConduitIO/go-mysql#1 is released, stops the source with a coded error: a float
// has already lost digits, and rounding it to text is the silent coercion #191
// removes.
func TestSchemaMapper_FloatDecimalFailsClosed(t *testing.T) {
	is := is.New(t)
	m := newSchemaMapper(strictTypes())
	m.colTypes["d"] = &avroNamedType{Name: "d", avroType: avroType{Type: avro.String, isDecimal: true}, scale: 2}

	_, err := m.formatValue(context.Background(), "d", float64(1234.5))
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodeLossyDecimal)

	v, err := m.formatValue(context.Background(), "d", []byte("1234.50"))
	is.NoErr(err)
	is.Equal(v, "1234.50")
}

// TestSchema_DecimalIsAnExactString pins the payload schema: a DECIMAL is a
// string, a nullable column is a union with null (null first), a NOT NULL column
// is the bare type.
func TestSchema_DecimalIsAnExactString(t *testing.T) {
	is := is.New(t)
	rec, err := buildRecordSchema("t", []*avroNamedType{
		{Name: "d", avroType: avroType{Type: avro.String, isDecimal: true}, nullable: true},
		{Name: "dn", avroType: avroType{Type: avro.String, isDecimal: true}},
		{Name: "n", avroType: avroType{Type: avro.Int}, nullable: true},
	})
	is.NoErr(err)
	is.Equal(rec.String(), `{"name":"mysql.t","type":"record","fields":[{"name":"d","type":["null","string"]},{"name":"dn","type":"string"},{"name":"n","type":["null","int"]}]}`)
}

// The values the mapper emits must encode under the schema it registers, and
// decode back to the same values: nil for NULL, the bare value otherwise, for
// every nullable shape (primitive and fixed).
func TestSchema_NullableValuesRoundTripThroughAvro(t *testing.T) {
	is := is.New(t)
	cols := []*avroNamedType{
		{Name: "n", avroType: avroType{Type: avro.Int}, nullable: true},
		{Name: "s", avroType: avroType{Type: avro.String}, nullable: true},
		{Name: "d", avroType: avroType{Type: avro.String, isDecimal: true}, nullable: true},
		{Name: "b", avroType: avroType{Type: avro.Fixed, isBit: true}, nullable: true},
		{Name: "raw", avroType: avroType{Type: avro.Bytes}, nullable: true},
	}
	rec, err := buildRecordSchema("t", cols)
	is.NoErr(err)
	// The codec the SDK encodes with: it wraps and unwraps union values.
	serde, err := cavro.Parse([]byte(rec.String()))
	is.NoErr(err)

	for name, row := range map[string]map[string]any{
		"all null":   {"n": nil, "s": nil, "d": nil, "b": nil, "raw": nil},
		"all values": {"n": int32(5), "s": "x", "d": bigDecimal, "b": [8]byte{0, 0, 0, 0, 0, 0, 0, 3}, "raw": []byte("r")},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			enc, err := serde.Marshal(row)
			is.NoErr(err)
			got := map[string]any{}
			is.NoErr(serde.Unmarshal(enc, &got))
			// Compared by value: the codec decodes an int as int, and a fixed as an array.
			is.Equal(fmt.Sprint(got), fmt.Sprint(row))
		})
	}
}

// The destination writes what the source now emits: a nil field is a NULL in the
// target, not a zero, and a decimal string keeps all its digits.
func TestDestination_WritesNullAndExactDecimal(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	createFidelityTable(is, db)
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + fidelityTable) })

	dest, cleanup := testDestination(ctx, is)
	defer cleanup()

	md := opencdc.Metadata{}
	md.SetCollection(fidelityTable)
	rec := opencdc.Record{
		Operation: opencdc.OperationSnapshot,
		Metadata:  md,
		Key:       opencdc.StructuredData{"id": int64(1)},
		Payload: opencdc.Change{After: opencdc.StructuredData{
			"id": int64(1), "n": nil, "s": nil, "d": bigDecimal, "b": nil, "nn": int64(0), "dn": "1.50",
		}},
	}
	n, err := dest.Write(ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.Equal(n, 1)

	var got struct {
		N  *int
		S  *string
		D  string
		DN string
	}
	is.NoErr(db.Raw("SELECT n AS n, s AS s, CAST(d AS CHAR) AS d, CAST(dn AS CHAR) AS dn FROM " + fidelityTable + " WHERE id = 1").Scan(&got).Error)
	is.True(got.N == nil) // NULL, not 0
	is.True(got.S == nil) // NULL, not ""
	is.Equal(got.D, bigDecimal)
	is.Equal(got.DN, "1.50")
}
