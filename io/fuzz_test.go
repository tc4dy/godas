package io_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/tc4dy/godas/io"
)

func FuzzReadCSV(f *testing.F) {
	f.Add([]byte("a,b\n1,2\n3,4\n"))
	f.Add([]byte("name,score\nalice,1.5\nbob,NA\n"))
	f.Add([]byte("x\n"))
	f.Add([]byte(""))
	f.Add([]byte("a,b\n\"unterminated,1\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			data = data[:1<<16]
		}
		path := filepath.Join(t.TempDir(), "fuzz.csv")
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Fatal(err)
		}
		df, err := io.ReadCSV(path)
		if err == nil {
			if df == nil {
				t.Fatal("nil dataframe without error")
			}
			if err := df.Validate(); err != nil {
				t.Fatalf("invalid dataframe: %v", err)
			}
		}
		df2, err2 := io.ReadCSV(path, io.WithNoHeader())
		if err2 == nil {
			if df2 == nil {
				t.Fatal("nil headerless dataframe without error")
			}
			if err := df2.Validate(); err != nil {
				t.Fatalf("invalid headerless dataframe: %v", err)
			}
		}
	})
}

func FuzzReadJSON(f *testing.F) {
	f.Add([]byte(`[{"a":1,"b":"x"},{"a":2,"b":null}]`))
	f.Add([]byte(`[{"a":1.5,"b":true},{"a":null,"b":false}]`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`[{"a":[1,2],"b":{"c":3}}]`))
	f.Add([]byte(`not json`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			data = data[:1<<16]
		}
		path := filepath.Join(t.TempDir(), "fuzz.json")
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Fatal(err)
		}
		df, err := io.ReadJSON(path)
		if err == nil {
			if df == nil {
				t.Fatal("nil dataframe without error")
			}
			if err := df.Validate(); err != nil {
				t.Fatalf("invalid dataframe: %v", err)
			}
		}
		ndPath := filepath.Join(t.TempDir(), "fuzz.ndjson")
		if err := os.WriteFile(ndPath, data, 0644); err != nil {
			t.Fatal(err)
		}
		nd, err := io.ReadNDJSON(ndPath)
		if err == nil {
			if nd == nil {
				t.Fatal("nil ndjson dataframe without error")
			}
			if err := nd.Validate(); err != nil {
				t.Fatalf("invalid ndjson dataframe: %v", err)
			}
		}
	})
}
