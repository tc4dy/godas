package io_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tc4dy/godas/io"
)

func BenchmarkReadCSV(b *testing.B) {
	tmp := b.TempDir()
	path := filepath.Join(tmp, "bench.csv")
	var sb strings.Builder
	sb.WriteString("id,name,value,flag\n")
	for i := 0; i < 100000; i++ {
		sb.WriteString(fmt.Sprintf("%d,name%d,%.2f,true\n", i, i, float64(i)*1.5))
	}
	if err := os.WriteFile(path, []byte(sb.String()), 0644); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := io.ReadCSV(path); err != nil {
			b.Fatal(err)
		}
	}
}
