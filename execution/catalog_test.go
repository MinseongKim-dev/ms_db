package execution

import (
	"errors"
	"os"
	"path/filepath"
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

// A directory written by another on-disk format is refused with a clear
// error instead of being misread (rows shifted by the row header byte).
func TestCatalogRejectsOtherFormat(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir, 8)
	if err != nil {
		t.Fatal(err)
	}
	cat.Close()
	if _, err := OpenCatalog(dir, 8); err != nil {
		t.Fatalf("reopening same format: %v", err)
	}

	// Simulate an older format.
	if err := os.WriteFile(filepath.Join(dir, formatFile), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCatalog(dir, 8); !errors.Is(err, ErrIncompatibleFormat) {
		t.Fatalf("format 1 dir: err=%v, want ErrIncompatibleFormat", err)
	}
	// A catalog with no format marker at all predates versioning.
	os.Remove(filepath.Join(dir, formatFile))
	if _, err := OpenCatalog(dir, 8); !errors.Is(err, ErrIncompatibleFormat) {
		t.Fatalf("unversioned dir: err=%v, want ErrIncompatibleFormat", err)
	}
}

func TestCatalogRejectsReservedNames(t *testing.T) {
	cat, err := OpenCatalog(t.TempDir(), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if _, err := cat.CreateTable("select", usersCols()); err == nil {
		t.Fatal("table named select accepted")
	}
	if _, err := cat.CreateTable("t", []Column{{Name: "from", Type: TypeInt}}); err == nil {
		t.Fatal("column named from accepted")
	}
	if _, err := cat.CreateTable("commit", []Column{{Name: "set", Type: TypeInt}}); err != nil {
		t.Fatalf("unreserved names rejected: %v", err)
	}
}
