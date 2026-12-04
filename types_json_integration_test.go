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
	"testing"

	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

// A JSON column's text, in the snapshot and in CDC, in legacy and in strict mode.
//
// Regression test for the review of #265: UseDecimal made go-mysql's JSON decoder
// turn a JSON DECIMAL into a decimal.Decimal, and the column's text changed in CDC
// in both modes ("1.50" became "1.5"), a silent change of data in legacy. The
// type semantics do not change JSON in either mode: strict delivers what legacy
// and the previous release deliver.
//
// The disagreement between the two paths (the snapshot delivers MySQL's text, CDC
// re-marshals the decoded document and quotes its numbers) is a separate,
// pre-existing gap, tracked in #267. It is kept here as an expected failure: the
// test fails when the paths start to agree, so the fix removes the pin.
func TestSource_JSONColumnText(t *testing.T) {
	const (
		table        = "json_text"
		snapshotText = `{"a": 1.50, "b": 2.5}`
		cdcText      = `{"a":"1.50","b":"2.5"}`
	)
	for _, mode := range []string{"legacy", "strict"} {
		t.Run(mode, func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)
			is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
			is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, j JSON NOT NULL)").Error)
			t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
			const doc = "JSON_OBJECT('a', CAST(1.50 AS DECIMAL(4,2)), 'b', 2.5)"
			is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1, " + doc + ")").Error)

			source := testSourceOpen(ctx, is, map[string]string{"tables": "^" + table + "$", "types.mode": mode}, nil)
			t.Cleanup(func() { teardownForCleanup(source) })
			is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (2, " + doc + ")").Error)
			is.NoErr(db.Exec("UPDATE " + table + " SET j = JSON_OBJECT('a', CAST(1.50 AS DECIMAL(4,2)), 'b', 2.5, 'c', CAST(1.50 AS DECIMAL(4,2))) WHERE id = 2").Error)

			recs, err := collect(ctx, is, source)
			is.NoErr(err)
			var snapshot, create string
			var updateBefore, updateAfter string
			for _, r := range recs {
				switch r.Operation { //nolint:exhaustive // the three that matter
				case opencdc.OperationSnapshot:
					snapshot = afterOf(r)["j"].(string)
				case opencdc.OperationCreate:
					create = afterOf(r)["j"].(string)
				case opencdc.OperationUpdate:
					updateBefore = r.Payload.Before.(opencdc.StructuredData)["j"].(string)
					updateAfter = afterOf(r)["j"].(string)
				}
			}
			is.Equal(snapshot, snapshotText)
			is.Equal(create, cdcText)
			is.Equal(updateBefore, cdcText)
			is.Equal(updateAfter, `{"a":"1.50","b":"2.5","c":"1.50"}`)

			// The expected failure (#267): the two paths disagree for the same document.
			is.True(snapshot != create) // when this fails, the gap is fixed: remove the pin
		})
	}
}
