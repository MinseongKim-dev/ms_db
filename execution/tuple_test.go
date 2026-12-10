package execution

import (
	"math"
	"strings"
	"testing"

	"github.com/MinseongKim-dev/ms_db/storage"
)

func TestTupleRoundTrip(t *testing.T) {
	s := NewSchema(
		Column{Name: "id", Type: TypeInt},
		Column{Name: "name", Type: TypeVarchar},
		Column{Name: "score", Type: TypeInt},
	)
	cases := []Tuple{
		{IntValue(1), StrValue("alice"), IntValue(90)},
		{IntValue(math.MinInt64), StrValue(""), IntValue(math.MaxInt64)},
		{Null(), Null(), Null()},
		{IntValue(-7), StrValue("한글 ✓ 'quote'"), Null()},
		{IntValue(0), StrValue(strings.Repeat("x", 3000)), IntValue(0)},
	}
	for i, tup := range cases {
		b, err := EncodeTuple(s, tup)
		if err != nil {
			t.Fatalf("case %d: encode: %v", i, err)
		}
		got, err := DecodeTuple(s, b)
		if err != nil {
			t.Fatalf("case %d: decode: %v", i, err)
		}
		if len(got) != len(tup) {
			t.Fatalf("case %d: got %d values, want %d", i, len(got), len(tup))
		}
		for j := range tup {
			if !got[j].Equal(tup[j]) {
				t.Fatalf("case %d col %d: got %v, want %v", i, j, got[j], tup[j])
			}
		}
	}
}

func TestTupleEncodeRejectsMismatch(t *testing.T) {
	s := NewSchema(Column{Name: "id", Type: TypeInt}, Column{Name: "name", Type: TypeVarchar})
	bad := []Tuple{
		{IntValue(1)}, // too few
		{IntValue(1), StrValue("a"), IntValue(2)},                              // too many
		{StrValue("1"), StrValue("a")},                                         // wrong type
		{IntValue(1), StrValue(strings.Repeat("y", storage.MaxHeapTupleSize))}, // too large for a page
	}
	for i, tup := range bad {
		if _, err := EncodeTuple(s, tup); err == nil {
			t.Fatalf("case %d: encode of mismatched tuple succeeded", i)
		}
	}
	if _, err := DecodeTuple(s, []byte{1, 2}); err == nil {
		t.Fatal("decode of truncated bytes succeeded")
	}
}

func TestValueCompare(t *testing.T) {
	if c, err := Compare(IntValue(-1), IntValue(2)); err != nil || c >= 0 {
		t.Fatalf("-1 vs 2: c=%d err=%v", c, err)
	}
	if c, err := Compare(StrValue("b"), StrValue("a")); err != nil || c <= 0 {
		t.Fatalf("b vs a: c=%d err=%v", c, err)
	}
	if _, err := Compare(IntValue(1), StrValue("1")); err == nil {
		t.Fatal("INT vs VARCHAR compare succeeded")
	}
}
