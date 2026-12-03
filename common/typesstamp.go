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

package common

import (
	"fmt"
	"strings"
)

// Values of the type settings, as written in a position and in the
// configuration.
const (
	TypesModeStrict = "strict"
	TypesModeLegacy = "legacy"

	TypesDecimalString = "string"
	TypesDecimalDouble = "double"

	TypesBigintLong   = "long"
	TypesBigintString = "string"
)

// TypesStamp is the whole resolved type configuration a position was written
// under. It is the whole configuration, not only the mode, because the decimal
// and unsigned settings change the Avro type of existing columns exactly as the
// mode does. Legacy mode is never stamped: an unstamped position is a legacy
// position.
type TypesStamp struct {
	Mode           string `json:"mode"`
	Decimal        string `json:"decimal"`
	BigintUnsigned string `json:"bigint_unsigned"`
}

// Name is "<mode>/<decimal>/<bigintUnsigned>", for example "strict/string/long",
// the form the switch token (types.acceptChangeFrom) takes. A nil stamp is
// "legacy".
func (s *TypesStamp) Name() string {
	if s == nil {
		return TypesModeLegacy
	}
	return s.Mode + "/" + s.Decimal + "/" + s.BigintUnsigned
}

// ParseTypesStampName parses a stamp name. "legacy" is the nil stamp.
func ParseTypesStampName(name string) (*TypesStamp, error) {
	if name == TypesModeLegacy {
		return nil, nil //nolint:nilnil // legacy is the nil stamp
	}
	parts := strings.Split(name, "/")
	if len(parts) != 3 {
		return nil, fmt.Errorf("stamp name %q is not \"legacy\" or \"strict/<decimal>/<bigintUnsigned>\"", name)
	}
	s := &TypesStamp{Mode: parts[0], Decimal: parts[1], BigintUnsigned: parts[2]}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return s, nil
}

// Validate reports whether the stamp holds values this build knows. A stamp
// from a newer build with another value is refused, never guessed.
func (s *TypesStamp) Validate() error {
	if s.Mode != TypesModeStrict {
		return fmt.Errorf("unknown types mode %q in the position's type stamp", s.Mode)
	}
	switch s.Decimal {
	case TypesDecimalString, TypesDecimalDouble:
	default:
		return fmt.Errorf("unknown types.decimal %q in the position's type stamp", s.Decimal)
	}
	switch s.BigintUnsigned {
	case TypesBigintLong, TypesBigintString:
	default:
		return fmt.Errorf("unknown types.bigintUnsigned %q in the position's type stamp", s.BigintUnsigned)
	}
	return nil
}
