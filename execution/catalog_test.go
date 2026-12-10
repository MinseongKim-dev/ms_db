package execution

import (
	"testing"
)

func usersCols() []Column {
	return []Column{{Name: "id", Type: TypeInt}, {Name: "name", Type: TypeVarchar}}
}

func TestCatalogCreateAndReopen(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir, 8)
	if err != nil {
		t.Fatal(err)
	}
	users, err := cat.CreateTable("users", usersCols())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateTable("users", usersCols()); err == nil {
		t.Fatal("duplicate CREATE TABLE succeeded")
	}
	if _, err := cat.CreateTable("orders", []Column{{Name: "uid", Type: TypeInt}}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if _, err := users.Insert(Tuple{IntValue(int64(i)), StrValue("u")}); err != nil {
			t.Fatal(err)
		}
	}
	if n := cat.PinnedPages(); n != 0 {
		t.Fatalf("%d pages pinned after inserts", n)
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}

	cat, err = OpenCatalog(dir, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	got := cat.Tables()
	if len(got) != 2 || got[0] != "orders" || got[1] != "users" {
		t.Fatalf("tables after reopen = %v, want [orders users]", got)
	}
	users, err = cat.Table("users")
	if err != nil {
		t.Fatal(err)
	}
	if c := users.Schema.Columns; len(c) != 2 || c[1].Name != "name" || c[1].Type != TypeVarchar {
		t.Fatalf("schema after reopen = %+v", c)
	}
	rows, err := Collect(NewSeqScan(users, "users"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 500 {
		t.Fatalf("scan after reopen returned %d rows, want 500", len(rows))
	}
	if _, err := cat.Table("missing"); err == nil {
		t.Fatal("lookup of missing table succeeded")
	}
}

func TestCatalogRejectsBadDefinitions(t *testing.T) {
	cat, err := OpenCatalog(t.TempDir(), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	bad := []struct {
		name string
		cols []Column
	}{
		{"../escape", usersCols()},
		{"", usersCols()},
		{"nocols", nil},
		{"dupcols", []Column{{Name: "a", Type: TypeInt}, {Name: "a", Type: TypeInt}}},
	}
	for _, b := range bad {
		if _, err := cat.CreateTable(b.name, b.cols); err == nil {
			t.Fatalf("CreateTable(%q, %v) succeeded", b.name, b.cols)
		}
	}
}
