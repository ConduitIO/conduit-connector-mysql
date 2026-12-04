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
	"math/big"
	"strconv"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	"github.com/iskorotkov/avro/v2"
	"pgregory.net/rapid"
)

// decimalText generates the text MySQL prints for DECIMAL(p,s).
func decimalText() *rapid.Generator[string] {
	return rapid.Custom(func(t *rapid.T) string {
		scale := rapid.IntRange(0, 30).Draw(t, "scale")
		digits := rapid.IntRange(1, 65-scale).Draw(t, "int digits")
		var b strings.Builder
		if rapid.Bool().Draw(t, "negative") {
			b.WriteByte('-')
		}
		for i := 0; i < digits; i++ {
			b.WriteByte(byte('0' + rapid.IntRange(0, 9).Draw(t, "digit")))
		}
		if scale > 0 {
			b.WriteByte('.')
			for i := 0; i < scale; i++ {
				b.WriteByte(byte('0' + rapid.IntRange(0, 9).Draw(t, "frac digit")))
			}
		}
		return b.String()
	})
}

// TestSchemaMapper_PropertyDecimalString: formatting a decimal text under
// types.decimal=string is the identity, byte for byte, for every text MySQL
// prints (trailing zeros, negatives, 65 digits); under double the text that
// parses halts or round-trips, never falls back to the raw value.
func TestSchemaMapper_PropertyDecimalString(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		text := decimalText().Draw(t, "text")

		str := newSchemaMapper(strictTypes())
		str.colTypes["d"] = &avroNamedType{Name: "d", avroType: avroType{Type: avro.String, isDecimal: true}}
		for _, in := range []any{[]byte(text), text} {
			got, err := str.formatValue(context.Background(), "d", in)
			if err != nil || got != text {
				t.Fatalf("string mode: %q -> %v, %v", text, got, err)
			}
		}

		dbl := newSchemaMapper(legacyTypes())
		dbl.colTypes["d"] = &avroNamedType{Name: "d", avroType: avroType{Type: avro.Double, isDecimal: true}}
		got, err := dbl.formatValue(context.Background(), "d", []byte(text))
		want, perr := strconv.ParseFloat(text, 64)
		switch {
		case perr != nil && err == nil:
			t.Fatalf("double mode accepted %q (%v), which does not parse", text, got)
		case perr == nil && (err != nil || got != want):
			t.Fatalf("double mode: %q -> %v, %v, want %v", text, got, err, want)
		}
	})
}

// TestSchemaMapper_PropertyUnsignedString: every uint64 formats to its decimal
// digits under types.bigintUnsigned=string, and under long it is the int64 below
// 2^63 and a stable halt above.
func TestSchemaMapper_PropertyUnsignedString(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.Uint64().Draw(t, "value")

		cfg := typesConfig{Mode: "strict", Decimal: "string", BigintUnsigned: "string"}
		m := newSchemaMapper(newTypesState(cfg, phaseNone))
		m.colTypes["u"] = &avroNamedType{Name: "u", avroType: avroType{Type: avro.String, unsignedBigint: true}}
		for _, in := range []any{v, []byte(strconv.FormatUint(v, 10))} {
			got, err := m.formatValue(context.Background(), "u", in)
			if err != nil || got != strconv.FormatUint(v, 10) {
				t.Fatalf("string: %d -> %v, %v", v, got, err)
			}
		}

		l := newSchemaMapper(strictTypes())
		l.colTypes["u"] = &avroNamedType{Name: "u", avroType: avroType{Type: avro.Long, unsignedBigint: true}}
		got, err := l.formatValue(context.Background(), "u", v)
		if v <= 1<<63-1 {
			if err != nil || got != int64(v) {
				t.Fatalf("long: %d -> %v, %v", v, got, err)
			}
		} else if err == nil {
			t.Fatalf("long: %d did not halt (got %v)", v, got)
		}
	})
}

// TestResolveTypes_PropertyNeverSilent: for any input, stamp, phase and stage, the
// resolution either fails with a coded error or yields a configuration; and a
// configuration that differs from the stamp is only ever accepted in the cdc phase
// with the token naming the stamp.
func TestResolveTypes_PropertyNeverSilent(t *testing.T) {
	modes := []string{"", "strict", "legacy"}
	decimals := []string{"", "string", "double"}
	bigints := []string{"", "long", "string"}
	rapid.Check(t, func(t *rapid.T) {
		in := typesInput{
			Mode:           rapid.SampledFrom(modes).Draw(t, "mode"),
			Decimal:        rapid.SampledFrom(decimals).Draw(t, "decimal"),
			BigintUnsigned: rapid.SampledFrom(bigints).Draw(t, "bigint"),
		}
		var stamp *common.TypesStamp
		if rapid.Bool().Draw(t, "stamped") {
			stamp = &common.TypesStamp{
				Mode:           "strict",
				Decimal:        rapid.SampledFrom(decimals[1:]).Draw(t, "stamp decimal"),
				BigintUnsigned: rapid.SampledFrom(bigints[1:]).Draw(t, "stamp bigint"),
			}
		}
		if rapid.Bool().Draw(t, "token") {
			in.AcceptChangeFrom = rapid.SampledFrom([]string{"legacy", "strict/string/long", "strict/double/long", "strict/string/string", "strict/double/string"}).Draw(t, "token")
		}
		phase := rapid.SampledFrom([]typesPhase{phaseNone, phaseSnapshot, phaseCDC}).Draw(t, "phase")
		if stamp != nil && phase == phaseNone {
			phase = phaseCDC // a stamp lives in a position
		}
		stage := rapid.SampledFrom([]releaseStage{stageN, stageN1, stageN2}).Draw(t, "stage")

		d, err := resolveTypes(in, stamp, phase, stage)
		if err != nil {
			if _, ok := err.(*Error); !ok { //nolint:errorlint // the concrete type is what is asserted
				t.Fatalf("an uncoded error: %v", err)
			}
			return
		}
		if d.switchedFrom != "" {
			// A switch: cdc phase only, and the token named what is replaced.
			if phase != phaseCDC {
				t.Fatalf("switched in phase %s", phase)
			}
			if in.AcceptChangeFrom != d.switchedFrom {
				t.Fatalf("switched from %q with token %q", d.switchedFrom, in.AcceptChangeFrom)
			}
		}
		if stamp != nil && d.switchedFrom == "" && d.cfg != cfgOf(stamp) {
			t.Fatalf("configuration %v differs from the stamp %v with no switch", d.cfg, cfgOf(stamp))
		}
		_ = big.NewInt
	})
}

func FuzzDecimalSize(f *testing.F) {
	for _, s := range []string{"decimal(30,10)", "decimal(10)", "numeric(10, 2) unsigned", "decimal(65,30)", "varchar(5)", "decimal(", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		p, s := decimalSize(raw)
		if p < 0 || s < 0 {
			t.Fatalf("negative size for %q: %d,%d", raw, p, s)
		}
	})
}
