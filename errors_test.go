package godas_test

import (
	"errors"
	"testing"

	godas "github.com/tc4dy/godas"
)

func TestGodasError(t *testing.T) {
	base := errors.New("boom")
	err := godas.Wrap("read", "parse", base)
	if err == nil {
		t.Fatal("expected error")
	}
	ge, ok := godas.AsGodasError(err)
	if !ok {
		t.Fatal("expected GodasError")
	}
	if ge.Code != "parse" || ge.Op != "read" {
		t.Fatalf("unexpected fields: %+v", ge)
	}
	if !errors.Is(err, base) {
		t.Fatal("expected unwrap to base")
	}
	if !errors.Is(err, &godas.GodasError{Op: "read", Code: "parse"}) {
		t.Fatal("expected Is match")
	}
	if godas.CodeOf(err) != "parse" {
		t.Fatalf("unexpected code %q", godas.CodeOf(err))
	}
	withCol := godas.WithColumn(ge, "x")
	if withCol.Column != "x" || ge.Column != "" {
		t.Fatal("WithColumn should copy")
	}
	withRow := godas.WithRow(ge, 3)
	if withRow.Row != 3 || ge.Row != -1 {
		t.Fatal("WithRow should copy")
	}
	if godas.Wrap("x", "y", nil) != nil {
		t.Fatal("wrap nil should be nil")
	}
	if godas.NewError("op", "code", "bad").Error() == "" {
		t.Fatal("expected message")
	}
	var nilErr *godas.GodasError
	if nilErr.Error() == "" {
		t.Fatal("expected nil error string")
	}
	if nilErr.Unwrap() != nil {
		t.Fatal("expected nil unwrap")
	}
	if godas.WithColumn(nil, "x") != nil || godas.WithRow(nil, 1) != nil {
		t.Fatal("nil copy should stay nil")
	}
	godas.LogError(nil, err)
	godas.LogError(nil, nil)
}
