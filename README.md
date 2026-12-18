![Godas Banner](repoAssets/godasbanner.png)
# GODAS | Go Data Analysis Suite (Godas Project)

<div align="center">

[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go)](https://golang.org/)
[![Version](https://img.shields.io/badge/version-1.1.5-6A4E9C?style=flat-square)](https://github.com/tc4dy/godas)
[![License](https://img.shields.io/badge/License-MIT-6A4E9C?style=flat-square)](LICENSE)
[![CI](https://img.shields.io/github/actions/workflow/status/tc4dy/godas/go.yml?branch=main&style=flat-square&label=CI&color=28A745)](https://github.com/tc4dy/godas/actions)
[![Awesome](https://img.shields.io/badge/Awesome-FFA500?style=flat-square&logo=awesome&logoColor=white)](https://github.com/avelino/awesome-go)
[![Coverage](https://img.shields.io/badge/coverage-68.8%25-6A4E9C?style=flat-square)](#testing)
[![Go Reference](https://img.shields.io/badge/Go-Reference-00ADD8?style=flat-square&logo=go)](https://pkg.go.dev/github.com/tc4dy/godas)

**A high-performance, idiomatic data analysis library for Go.**

*Type-safe columnar data structures · Expressive expressions · Concurrent aggregation · Multi-format I/O · Streaming pipelines*

</div>

---

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Core Concepts](#core-concepts)
  - [Series and Types](#series-and-types)
  - [Series Transforms and Windows](#series-transforms-and-windows)
  - [DataFrame](#dataframe)
  - [DataFrame Transforms](#dataframe-transforms)
  - [Expressions](#expressions)
  - [Aggregations and Grouping](#aggregations-and-grouping)
  - [Joins](#joins)
  - [Statistics](#statistics)
  - [Streaming](#streaming)
  - [Errors and Diagnostics](#errors-and-diagnostics)
- [I/O Formats](#io-formats)
- [CLI Tool](#cli-tool)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [Changelog](#changelog)

---

## Overview

`godas` is a structured data manipulation library for Go, designed for analytical workloads that demand type safety, predictable memory layout, and concurrent execution. It provides a cohesive API for loading, transforming, aggregating, and exporting tabular data with full support for null semantics across all operations.

It is built around a columnar in-memory model: each column is a strongly typed `Series`, and a `DataFrame` is an ordered collection of those columns. This design keeps allocations low during bulk operations and makes parallelism straightforward.

---

## Features

### Data Structures and Types

| Feature | Details |
|---|---|
| **Typed Series** | `Float64`, `Int64`, `String`, `Bool`, and `Time` with per-element null tracking |
| **Null semantics** | Explicit null bitmap for every dtype; NaN is also treated as null in `Float64` columns |
| **Construction helpers** | `NewFloat64`, `NewInt64`, `NewString`, `NewBool`, `NewTime`, `FromValues`, `Coerce` |
| **Type conversion** | `Cast` on a series, `Cast`, `CastAll`, `CastColumns` on a dataframe |
| **Value editing** | `FillNull`/`FillNA`, `Replace`, `Clip`, `Map`, `Apply`, `Compare`, `Unique` |
| **Immutable operations** | Transformations return new structures; originals are never mutated |

### Filtering and Expressions

| Feature | Details |
|---|---|
| **Comparisons** | `Gt`, `Gte`, `Lt`, `Lte`, `Eq`, `Neq`, `Between` for literals and column-to-column comparisons |
| **Null checks** | `IsNull`, `IsNotNull` |
| **String predicates** | `Contains`, `StartsWith`, `EndsWith`, `Matches` (regular expressions), typed `In` |
| **Logical composition** | `And`, `Or`, `Not` with short-circuit evaluation and shared subexpression caching |
| **Value expressions** | Arithmetic `Add`, `Sub`, `Mul`, `Div`, `Mod`, `Pow`, then `Abs`, `Round`, `Floor`, `Ceil`, `Sqrt`, `Log`, `Log10`, `Exp`, `Neg` |
| **String transforms** | `Lower`, `Upper`, `Trim`, `Len`, `Substr`, `Concat`, `Cast`, `Fill`, `Replace` |
| **Date parts** | `Year`, `Month`, `Day`, `DayOfWeek`, `Hour`, `Minute`, `Second` |
| **Conditionals** | `When(cond, then).Else(other)` |

### Aggregations and Grouping

| Feature | Details |
|---|---|
| **Aggregations** | `Sum`, `Mean`, `Min`, `Max`, `Count`, `Std`, `Median`, `First`, `Last`, `Var`/`Variance`, `Product`, `CountDistinct`, `Mode`, `ArgMin`, `ArgMax`, `Quantile`, `Percentile` |
| **Conditional aggs** | `SumIf`, `MeanIf`, `CountIf`, `MinIf`, `MaxIf`, `StdIf`, `VarIf` |
| **Multi-column aggs** | Pass several columns to one aggregation and use `Expand()` to inspect the generated list |
| **Direct evaluation** | `Agg.Evaluate`, `Agg.ResultDType`, `Agg.Cols`, `Agg.Kind`, `Agg.Cond`, `Agg.Quantile` |
| **Grouped frames** | `GroupBy`, `RollingGroupBy`, `OrderBy`, `Ungroup`, `Aggregate`, `AggregateContext`, `Apply`, `ApplyContext`, `Keys` |
| **Context support** | `AggregateContext`, `GroupedDF.ApplyContext`, `DataFrame.FilterContext`, `DataFrame.AggregateContext` |

### Joins

- **Inner**, **Left**, **Right**, **Full**, **Cross**, **LeftSemi**, and **LeftAnti** joins
- Multi-key joins and expression conditions using `LeftCol`/`RightCol` (or `L`/`R`)
- Numeric key widening for mixed `Int64`/`Float64` keys; null keys never match
- Configurable suffix for overlapping right columns; collisions return an error
- `Union`, `Concat`, and `UnionAll` for schema-compatible row concatenation

### I/O Formats

| Format | Read | Write | Notes |
|---|---|---|---|
| CSV | yes | yes | Delimiter, header, null token, worker count, column projection, filter, expected headers |
| TSV / PSV | yes | yes | Dedicated helpers using tab and pipe delimiters |
| Gzip | yes | yes | Automatic on `.gz` paths and on read via gzip magic detection |
| JSON | yes | yes | Array-of-objects; integral vs decimal inference, null preservation, filters and projection |
| NDJSON | yes | yes | Newline-delimited JSON, worker count, projection, filter, expected keys |
| Parquet | yes | yes | Batch size, workers, column projection, row-group selection, context, filter |
| Arrow IPC | yes | yes | `ReadIPC`/`WriteIPC`, aliases `ReadArrow`/`WriteArrow`, `ReadFeather`/`WriteFeather` |
| SQL | yes | yes | `ReadSQL`/`ReadSQLContext`/`ReadSQLQueryContext` and `WriteSQL`/`WriteSQLContext` |

### Streaming and Statistics

- Chunked streaming over CSV, JSON, NDJSON, and Parquet sources
- Chainable `Chunk`, `Workers`, `WithMaxMemory`, `WithProgress`, `Pipe`, `Map`, `Filter`, `FlatMap`, `RowMap`
- Concurrent `ForEachContext`, `Sink`, `Collect`, `ToCSV`, `ToNDJSON` with cancellation and panic recovery
- Statistics for numeric and categorical columns: quantiles, missing metrics, covariance, value counts, histograms, outliers, rolling windows, ranks
- Root error helpers (`GodasError`, `Wrap`, `CodeOf`, `LogError`) and a full command-line interface

---

## Installation

### Library

Drop the library into an existing Go module:

```bash
go get github.com/tc4dy/godas
```

You'll need **Go 1.22** or newer.

### CLI

The command line tool installs the same way:

```bash
go install github.com/tc4dy/godas/cmd/godas@latest
```

Or build it from a checkout:

```bash
git clone https://github.com/tc4dy/godas.git
cd godas
make build
make install
```

---

## Quick Start

Here's a small program that builds a frame in memory, filters it, groups by city, prints the result and writes it out as CSV.

```go
package main

import (
    "fmt"

    "github.com/tc4dy/godas/agg"
    "github.com/tc4dy/godas/dataframe"
    "github.com/tc4dy/godas/expr"
    "github.com/tc4dy/godas/io"
    "github.com/tc4dy/godas/series"
)

func main() {
    city := series.NewString("city", []string{"London", "Paris", "London", "Berlin", "Paris"})
    revenue := series.NewFloat64("revenue", []float64{120, 95, 140, 80, 110})
    active := series.NewBool("active", []bool{true, true, false, true, true})

    df, err := dataframe.New(city, revenue, active)
    if err != nil {
        panic(err)
    }

    filtered, err := df.Filter(
        expr.And(
            expr.Col("active").Eq(true),
            expr.Col("revenue").Gt(100.0),
        ),
    )
    if err != nil {
        panic(err)
    }

    result, err := filtered.
        GroupBy("city").
        Aggregate(
            agg.Sum("revenue").As("total_revenue"),
            agg.Count("revenue").As("n_deals"),
        )
    if err != nil {
        panic(err)
    }

    result.Print()

    if err := io.WriteCSV(result, "summary.csv"); err != nil {
        panic(err)
    }

    fmt.Printf("Wrote %d rows\n", result.NRows())
}
```

---

## Core Concepts

### Series and Types

Everything in godas starts with a `Series`: a typed, nullable one-dimensional array. A `DataFrame` is just a set of those columns sharing the same row count.

```go
floats := series.NewFloat64("price", []float64{9.99, 14.99, math.NaN()})
ints := series.NewInt64("qty", []int64{1, 5, 3})
labels := series.NewString("sku", []string{"A001", "A002", "A003"})
flags := series.NewBool("in_stock", []bool{true, false, true})
stamps := series.NewTime("created", []time.Time{time.Now().UTC()})

floats.IsNull(2)
value, ok := floats.GetFloat64(2)
_, _ = value, ok

inferred, err := series.FromValues("mixed", []any{int64(1), 2.5, nil})
_, _ = inferred, err

converted, err := labels.Cast(series.String)
_, _ = converted, err
```

Casting follows a few simple rules depending on the target dtype:

| Target dtype | Accepted values |
|---|---|
| `Float64` | `float64`, `float32`, and all signed or unsigned integer types |
| `Int64` | integer types and finite integral floats that fit in `int64` |
| `String` | `string` |
| `Bool` | `bool` |
| `Time` | `time.Time`, RFC3339/RFC3339Nano strings, or Unix seconds as `int64`/`int` |

Nulls are tracked in a separate bitmap, so the raw value slices stay dense. `GetFloat64`, `GetInt64`, `GetString`, `GetBool`, and `GetTime` return `ok == false` for nulls, while `ValueAt` gives back `nil`. If you need the underlying slices directly, use `RawFloats`, `RawInts`, `RawStrings`, `RawBools`, or `RawTimes`; `StringAt` renders a value for display and `Nulls()` hands back the bitmap itself.

Slicing, reordering and appending all return new series, so the original stays untouched:

```go
sub := floats.Slice(0, 2)
reordered := floats.Reorder([]int{2, 0, 1})
cloned := floats.Clone()
merged, err := floats.Append(series.NewFloat64("price", []float64{19.99}))
_, _ = sub, reordered, cloned, merged, err
```

### Series Transforms and Windows

Day-to-day column work is mostly mapping, filling and replacing values. Each method returns a fresh series:

```go
mapped, err := ints.Map(func(v any) (any, error) { return v.(int64) * 2, nil })
applied, err := ints.Apply(func(v any) (any, error) { return v.(int64) + 1, nil })
filled, err := floats.FillNull(0.0)
replaced, err := labels.Replace("A002", "B002")
clipped, err := floats.Clip(0, 100)
unique := labels.Unique()
cmp := labels.Compare(0, 1)
_, _, _, _, _, _, _ = mapped, applied, filled, replaced, clipped, unique, cmp
_, _ = err, error(nil)
```

Reductions are available straight on the series, which saves a round trip through the stats package:

```go
total := ints.Sum()
mean := ints.Mean()
lowest := ints.Min()
highest := ints.Max()
cleaned := floats.DropNull()
_, _, _, _, _ = total, mean, lowest, highest, cleaned
```

For time-ordered rows there are window and ranking helpers:

```go
shifted := ints.Shift(1)
diff, err := ints.Diff(1)
running, err := ints.CumSum()
rollMean, err := floats.RollingMean(3)
rollSum, err := floats.RollingSum(3)
rollStd, err := floats.RollingStd(3)
rollMin, err := floats.RollingMin(3)
rollMax, err := floats.RollingMax(3)
ranks := floats.Rank(false)
pctRanks := floats.PercentRank(false)
_, _ = shifted, diff, running, rollMean, rollSum, rollStd, rollMin, rollMax, ranks, pctRanks, err
```

`Shift(n)` puts the value from row `i` at row `i+n`, so the first `n` rows and anything shifted past the end become null. `Diff(periods)` subtracts the value from `periods` rows earlier. Rolling helpers require a positive window and return nulls until a full window is available.

### DataFrame

A `DataFrame` is an ordered collection of `Series` columns, all with the same number of rows. Most operations return a new frame and leave the input alone. The basics look like this:

```go
df, err := dataframe.New(city, revenue, active)

rows, cols := df.Shape()
names := df.ColumnNames()
types := df.DTypes()
hasCity := df.HasCol("city")
_, _, _, _, _ = rows, cols, names, types, hasCity

col, err := df.Col("revenue")
must := df.MustCol("revenue")
row, err := df.Row(0)
_, _, _, _ = col, must, row, err

selected, err := df.Select("city", "revenue")
dropped, err := df.Drop("active")
withNew, err := df.WithColumn(series.NewFloat64("cost", []float64{1, 2, 3, 4, 5}))
renamed, err := df.Rename("revenue", "sales")
reordered, err := df.SortBy("city", "asc", "revenue", "desc")
head := df.Head(2)
tail := df.Tail(2)
sliced, err := df.Slice(1, 4)
appended, err := df.Append(df)
cloned := df.Clone()
_, _, _, _, _, _, _, _, _, _, _, _ = selected, dropped, withNew, renamed, reordered, head, tail, sliced, appended, cloned, err, error(nil)
```

Once you have a frame, adding, dropping and reordering columns is straightforward:

```go
renamedMany, err := df.RenameAll(map[string]string{"city": "town"})
inserted, err := df.WithColumnAt(series.NewInt64("rank", []int64{1, 2, 3, 4, 5}), 1)
droppedMany, err := df.DropMany("city")
cleaned, err := df.DropByPrefix("tmp_")
columns, err := df.ReorderColumns("active", "city")
subset, err := df.WithColumns("city", "active")
sorted := df.MustSortBy("revenue", "asc")
single := df.MustSort("revenue", false)
droppedOne := df.MustDrop("active")
replaced := df.MustWithColumn(series.NewBool("active", []bool{true, true, true, true, true}))
_, _ = renamedMany, inserted, droppedMany, cleaned, columns, subset, sorted, single, droppedOne, replaced, err
```

`SortBy` expects alternating column and direction pairs (`asc` or `desc`). Sorting is stable and nulls end up at the bottom. `Describe()` gives back a `map[string]*stats.Summary`; numeric columns get count/mean/std/quantiles and categorical columns get unique/top/frequency instead.

### DataFrame Transforms

You can add computed columns from expressions or clean up existing ones without mutating the original frame:

```go
withExpr, err := df.WithExpr("net", expr.Col("revenue").Mul(0.85))
manyExpr, err := df.WithExprs(map[string]*expr.Column{
    "doubled": expr.Col("revenue").Mul(2.0),
    "is_large": expr.Col("revenue").Gt(100.0),
})
filled, err := df.FillNA(map[string]any{"revenue": 0.0})
filledAll, err := df.FillNA(0)
notNull, err := df.DropNA("revenue")
replaced, err := df.Replace(120.0, 125.0, "revenue")
clipped, err := df.Clip(50, 130, "revenue")
winsorized, err := df.Winsorize(0.05, 0.95, "revenue")
mapped, err := df.Map(func(v any) (any, error) { return v, nil })
mappedCol, err := df.MapColumn("revenue", func(v any) (any, error) { return v, nil })
applied, err := df.Apply(func(s *series.Series) (*series.Series, error) { return s.Clone(), nil })
_, _ = withExpr, manyExpr, filled, filledAll, notNull, replaced, clipped, winsorized, mapped, mappedCol, applied, err
```

Window and rank helpers follow a simple pattern. Without `With` they replace the source column; with `With` they append a new column under the name you pass:

```go
shifted, err := df.Shift("revenue", 1)
withShift, err := df.WithShift("revenue", "prev_revenue", 1)
diffed, err := df.Diff("revenue", 1)
withDiff, err := df.WithDiff("revenue", "change", 1)
running, err := df.CumSum("revenue")
withRunning, err := df.WithCumSum("revenue", "running_revenue")
rollMean, err := df.RollingMean("revenue", 2)
withRollMean, err := df.WithRollingMean("revenue", "avg2", 2)
withRollStd, err := df.WithRollingStd("revenue", "std2", 2)
withRollMin, err := df.WithRollingMin("revenue", "min2", 2)
withRollMax, err := df.WithRollingMax("revenue", "max2", 2)
withRollSum, err := df.WithRollingSum("revenue", "sum2", 2)
ranked, err := df.Rank("revenue", false)
withRank, err := df.WithRank("revenue", "rank", false)
withPctRank, err := df.WithPercentRank("revenue", "pct_rank", false)
_, _ = shifted, withShift, diffed, withDiff, running, withRunning, rollMean, withRollMean, withRollStd, withRollMin, withRollMax, withRollSum, ranked, withRank, withPctRank, err
```

Reshaping, binning, casting and sampling are all available on the frame as well:

```go
pivoted, err := df.Pivot("city", "active", "revenue", "sum")
melted, err := df.Melt([]string{"city"}, []string{"revenue"}, "metric", "amount")
exploded, err := df.Explode("tags", ",")
bins, err := df.Discretize("revenue", 4)
quantileBins, err := df.DiscretizeQuantile("revenue", 4)
casted, err := df.Cast("revenue", series.Int64)
allCasted, err := df.CastAll(series.Float64)
perColumn, err := df.CastColumns(map[string]series.DType{"revenue": series.Int64})
sample, err := df.Sample(2)
seededSample, err := df.SampleWithSeed(2, 42)
strata, err := df.StratifiedSample(2, "city", 42)
_, _ = pivoted, melted, exploded, bins, quantileBins, casted, allCasted, perColumn, sample, seededSample, strata, err
```

`Pivot` takes an aggregation name such as `sum`, `mean`/`avg`, `min`, `max`, `median`, `std`, `var`, or `count`. `Discretize` cuts a numeric column into equal-width buckets, while `DiscretizeQuantile` cuts on quantiles. `Explode` takes one or more separators and keeps a null for empty pieces.

### Expressions

Expressions are composable row predicates. You build one up, hand it to `Filter`, and get back a boolean mask underneath. Literals, null checks, string predicates and column-to-column comparisons all use the same `Col` entry point:

```go
expr.Col("age").Gt(30)
expr.Col("age").Gte(30)
expr.Col("age").Lt(30)
expr.Col("age").Lte(30)
expr.Col("age").Eq(30)
expr.Col("age").Neq(30)
expr.Col("age").Between(18, 65)
expr.Col("city").Eq("London")
expr.Col("city").Neq("Paris")
expr.Col("city").Contains("on")
expr.Col("city").StartsWith("L")
expr.Col("city").EndsWith("don")
expr.Col("city").Matches("^L.*n$")
expr.Col("city").In("London", "Berlin")
expr.Col("city").IsNull()
expr.Col("city").IsNotNull()
expr.Col("age").Gt(expr.Col("retirement_age"))
```

Combine them with `And`, `Or` and `Not`, or pick a value per row with `When`:

```go
expr.And(expr.Col("age").Gt(25), expr.Col("city").Eq("London"))
expr.Or(expr.Col("age").Lt(20), expr.Col("city").Eq("Paris"))
expr.Not(expr.Col("active").Eq(true))

tier := expr.When(expr.Col("revenue").Gte(100), "high").Else("standard")
```

The same expression types also produce values, which is what you want when building a new column:

```go
gross, err := expr.Col("price").Mul(expr.Col("qty")).Round(2).EvalValue(cols, rows)
discounted, err := expr.Col("price").Mul(0.9).Sub(expr.Col("coupon")).EvalValue(cols, rows)
upperCity, err := expr.Col("city").Upper().Concat("-").Concat(expr.Col("country")).EvalValue(cols, rows)
year, err := expr.Col("created").Year().EvalValue(cols, rows)
coerced, err := expr.Col("code").Cast(series.String).Fill("unknown").EvalValue(cols, rows)
_, _, _, _, _ = gross, discounted, upperCity, year, coerced
_ = err
```

The arithmetic and math methods on `*expr.Column` are `Add`, `Sub`, `Mul`, `Div`, `Mod`, `Pow`, `Abs`, `Round`, `Floor`, `Ceil`, `Sqrt`, `Log`, `Log10`, `Exp`, and `Neg`. Nulls flow through as nulls, division or modulo by zero yields null, and integer-only arithmetic stays `Int64` apart from division and power.

Column comparisons run row by row. When the two sides have different numeric dtypes they are compared as floats, and a null on either side never satisfies a predicate. Repeated subexpressions inside one evaluation are cached per column.

To use an expression on a frame, pass it to `Filter` or `WithExpr`:

```go
filtered, err := df.Filter(expr.Col("revenue").Gt(100.0))
withColumn, err := df.WithExpr("label", expr.When(expr.Col("revenue").Gte(100), "high").Else("standard"))
_, _ = filtered, withColumn, err
```

### Aggregations and Grouping

Aggregations are small values that know how to describe themselves and how to run on a series. Here are the built-in ones:

```go
agg.Sum("col")
agg.Mean("col")
agg.Min("col")
agg.Max("col")
agg.Count("col")
agg.Std("col")
agg.Median("col")
agg.First("col")
agg.Last("col")
agg.Var("col")
agg.Variance("col")
agg.Product("col")
agg.CountDistinct("col")
agg.Mode("col")
agg.ArgMin("col")
agg.ArgMax("col")
agg.Quantile("col", 0.25)
agg.Percentile("col", 90)
```

The `*If` variants take an extra expression and only aggregate the rows that pass it:

```go
agg.SumIf("revenue", expr.Col("active").Eq(true))
agg.MeanIf("revenue", expr.Col("active").Eq(true))
agg.CountIf(expr.Col("active").Eq(true))
agg.MinIf("revenue", expr.Col("active").Eq(true))
agg.MaxIf("revenue", expr.Col("active").Eq(true))
agg.StdIf("revenue", expr.Col("active").Eq(true))
agg.VarIf("revenue", expr.Col("active").Eq(true))
```

`As` sets the output name, `Expand` turns one multi-column aggregation into one per column, and `Evaluate` runs an aggregation directly against a series:

```go
totalAgg := agg.Sum("revenue").As("total_revenue")
expanded := agg.Sum("revenue", "cost").As("total").Expand()
kind := totalAgg.Kind()
columns := totalAgg.Cols()
value, err := totalAgg.Evaluate(revenue)
dtype := totalAgg.ResultDType(revenue)
_, _, _, _, _, _ = expanded, kind, columns, value, dtype, err
```

Aggregation defaults and output types:

| Aggregation | Default alias | Result dtype |
|---|---|---|
| `Sum`, `Mean`, `Min`, `Max`, `Std`, `Median`, `Var`, `Product`, `Quantile`, `Percentile` | `sum_col`, `mean_col`, etc. | `Float64` |
| `Count`, `CountDistinct`, `ArgMin`, `ArgMax` | `count_col`, etc. | `Int64` |
| `First`, `Last`, `Mode` | `first_col`, etc. | source dtype |

When you pass several columns to one aggregation, each output alias gets `_<column>` appended. `Expand()` returns the individual `Agg` values with those aliases already applied. `std`, `var`, covariance, and correlation use sample denominators (`n-1`). Nulls are ignored by aggregations; `Count("")` counts rows and uses the alias `count_`.

To group and aggregate, chain `GroupBy` into `Aggregate`:

```go
result, err := df.
    GroupBy("region", "category").
    Aggregate(
        agg.Sum("sales").As("total_sales"),
        agg.Mean("price").As("avg_price"),
        agg.Count("id").As("n_orders"),
        agg.Quantile("price", 0.95).As("p95_price"),
    )
```

A `GroupedDF` can also give you its keys, sort groups, build rolling groups, ungroup, or run a callback per group:

```go
grouped := df.GroupBy("region")
keys := grouped.Keys()
ordered := grouped.OrderBy("region", false)
rolling := df.RollingGroupBy(3, "region")
flat := ordered.Ungroup()
custom, err := grouped.Apply(func(group *dataframe.DataFrame) (*dataframe.DataFrame, error) {
    return group.Head(5), nil
})
_, _, _, _, _, _, _ = result, keys, ordered, rolling, flat, custom, err
_ = grouped
```

`RollingGroupBy(window, keys...)` and `GroupedDF.Rolling(window)` create rolling groups over ordered rows. `GroupedDF.Apply` calls your callback once per group and concatenates the frames it returns. `AggregateContext` and `ApplyContext` stop early when the context is canceled.

If you just want totals for the whole frame, skip `GroupBy` and call `Aggregate` directly:

```go
summary, err := df.Aggregate(agg.Sum("revenue"), agg.Mean("revenue"), agg.Count(""))
```

### Joins

The common join types are small helpers that take the two frames and the key columns:

```go
inner, err := join.Inner(left, right, "id")
leftOuter, err := join.Left(left, right, "customer_id")
rightOuter, err := join.Right(left, right, "customer_id")
full, err := join.Full(left, right, "id")
cross, err := join.Cross(left, right)
semi, err := join.LeftSemi(left, right, "id")
anti, err := join.LeftAnti(left, right, "id")
_, _ = inner, leftOuter, rightOuter, full, cross, semi, anti, err
```

For multi-key joins, custom suffixes, or joins driven by an expression, use `Run` with `Options`:

```go
result, err := join.Run(orders, customers, join.Options{
    How:    join.LeftJoin,
    On:     []string{"customer_id", "region"},
    Suffix: "_customer",
    Conditions: []expr.Expr{
        join.L("order_date").Gte(join.R("start_date")),
    },
})
```

`join.Run` takes `Options{How, On, Suffix, Conditions}`, and `join.MergeWithOptions` is an alias for the same thing. Inner, left, right, full, semi, and anti joins need keys in `On` unless you provide `Conditions`. Cross joins take neither. In condition joins, `join.LeftCol`/`join.L` and `join.RightCol`/`join.R` point at columns on the left and right frames.

A few behaviors are worth knowing before you rely on joins:

- Null join keys never match another null or value; unmatched outer rows keep nulls on the missing side.
- Right and full joins coalesce each key column, preferring left values and falling back to right values; mixed `Int64`/`Float64` key columns widen to `Float64`.
- Overlapping non-key columns from the right side receive the configured suffix; if that result collides with an existing left column, the join returns an error.
- `Union`, `Concat`, and `UnionAll` append rows and require matching column names and dtypes.

### Statistics

The stats package works on a single series and returns ordinary values:

```go
s, err := df.Col("revenue")

total := stats.Sum(s)
mean := stats.Mean(s)
std := stats.Std(s)
variance := stats.Var(s)
lowest := stats.Min(s)
highest := stats.Max(s)
median := stats.Median(s)
q25 := stats.Quantile(s, 0.25)
quartiles := stats.Quantiles(s, 0.25, 0.5, 0.75)
count := stats.Count(s)
nulls := stats.NullCount(s)
missing := stats.MissingCount(s)
ratio := stats.MissingRatio(s)
distinct := stats.CountDistinct(s)
product := stats.Product(s)
_, _, _, _, _, _, _, _, _, _, _, _, _, _, _ = total, mean, std, variance, lowest, highest, median, q25, quartiles, count, nulls, missing, ratio, distinct, product, err
```

For distributions and summaries there are value counts, mode, argmin/argmax, histograms, outlier checks and `Describe`:

```go
counts := stats.ValueCounts(s)
mode, ok := stats.Mode(s)
firstIdx := stats.ArgMin(s)
lastIdx := stats.ArgMax(s)
hist, err := stats.Histogram(s, 10)
binned, err := stats.HistogramEdges(s, []float64{0, 10, 50, 100})
iqrOutliers, err := stats.OutliersIQR(s, 1.5)
zOutliers, err := stats.OutliersZScore(s, 3.0)
summary := stats.Describe(s)
_, _, _, _, _, _, _, _, _, _, _ = counts, mode, ok, firstIdx, lastIdx, hist, binned, summary, iqrOutliers, zOutliers, err
```

`Describe` returns numeric fields (`Count`, `Mean`, `Std`, `Min`, `Q25`, `Median`, `Q75`, `Max`, `NNull`, `Kind`, `Numeric`) for `Float64` and `Int64` columns, and categorical fields (`Count`, `NNull`, `Unique`, `Top`, `Freq`, `Kind`, `Numeric`) for everything else.

Correlation, covariance, rolling stats and ranks are available too:

```go
corr := stats.Corr(s, other)
cov := stats.Covariance(s, other)
rollMean, err := stats.RollingMean(s, 5)
rollStd, err := stats.RollingStd(s, 5)
rollMin, err := stats.RollingMin(s, 5)
rollMax, err := stats.RollingMax(s, 5)
rollSum, err := stats.RollingSum(s, 5)
ranks := stats.Rank(s, true)
pct := stats.PercentRank(s, true)
top, err := df.ValueCounts("city")
_, _, _, _, _, _, _, _, _, _, _ = corr, cov, rollMean, rollStd, rollMin, rollMax, rollSum, ranks, pct, top, err
```

### Streaming

Streaming is meant for files that are too large, or just too awkward, to load in one go. You describe a pipeline and let chunks flow through it:

```go
err := stream.FromCSV("large_file.csv").
    Chunk(10000).
    Workers(4).
    WithMaxMemory(64 << 20).
    WithProgress(func(p stream.Progress) {
        fmt.Printf("%d chunks, %d rows, %d bytes\n", p.Chunks, p.Rows, p.Bytes)
    }).
    Filter(expr.Col("status").Eq("active")).
    Map(stream.Func(func(chunk *dataframe.DataFrame) (*dataframe.DataFrame, error) {
        return chunk.WithExpr("net", expr.Col("amount").Mul(0.8))
    })).
    Sink(func(chunk *dataframe.DataFrame) error {
        fmt.Println(chunk.NRows())
        return nil
    })
_ = err
```

The sources accept the same `io` options as regular reads:

```go
csvStream := stream.FromCSV("data.csv", io.WithNullValue("NA"))
jsonStream := stream.FromJSON("data.json", io.WithWorkers(2))
ndjsonStream := stream.FromNDJSON("data.ndjson", io.WithNDJSONWorkers(2))
parquetStream := stream.FromParquet("data.parquet", io.WithParquetColumns("id", "amount"))

collected, err := csvStream.Chunk(5000).Collect()
ctx, cancel := context.WithCancel(context.Background())
defer cancel()
collectedContext, err := jsonStream.Chunk(5000).CollectContext(ctx)
concurrentErr := ndjsonStream.Chunk(5000).Workers(3).ForEachContext(ctx, func(chunk *dataframe.DataFrame) error {
    return nil
})
reordered, err := parquetStream.Chunk(5000).
    Map(stream.RowMap(func(rec map[string]any) (map[string]any, error) {
        rec["flag"] = true
        return rec, nil
    })).
    FlatMap(func(chunk *dataframe.DataFrame) ([]*dataframe.DataFrame, error) {
        return []*dataframe.DataFrame{chunk.Head(100), chunk.Tail(100)}, nil
    }).
    Collect()
_, _, _, _, _ = collected, collectedContext, concurrentErr, reordered, err
```

Writing chunks back out works the same way:

```go
err := stream.FromCSV("data.csv").
    Chunk(5000).
    ToCSV("out.csv")
_ = err
```

`ToCSV` writes the header once no matter how many chunks pass through, supports `.gz` outputs, and deletes a partial file if something fails halfway. `ToNDJSON` writes one JSON object per line, and `WriteCSV`/`WriteNDJSON` are aliases. `WithMaxMemory(bytes)` rejects chunks or accumulated buffers that go over the limit with `*stream.InterruptError`. Panics inside `Pipe`, `Map`, `Filter`, `FlatMap`, or `RowMap` callbacks are recovered and returned as errors. `Progress` reports cumulative `Chunks`, `Rows`, `Bytes`, and a `Done` flag; when several workers run, progress callbacks are serialized with a mutex.

### Errors and Diagnostics

If you want errors from your own code to carry a little extra context, the root package has a small structured error type:

```go
base := godas.NewError("io", "parse", "could not parse row")
wrapped := godas.Wrap("io", "parse", err)
detailed := godas.WithColumn(godas.WithRow(base, 12), "amount")
code := godas.CodeOf(detailed)
found, ok := godas.AsGodasError(err)
logger := slog.Default()
godas.LogError(logger, detailed)
_, _, _ = wrapped, code, found
_, _ = ok, logger
```

`GodasError` has `Op`, `Code`, `Column`, `Row`, and `Err`, and supports `errors.Is`, `errors.As`, and `Unwrap`. `LogError` sends `op`, `code`, `column`, and `row` attributes to a `log/slog` logger. Most package functions already wrap failures with details like the file path, column name, or row index.

---

## I/O Formats

### CSV, TSV, PSV, and Gzip

CSV is usually the first thing you reach for. The options cover delimiters, null tokens, workers, column projection and post-read filtering, and the same style carries across the other formats:

```go
df, err := io.ReadCSV("data.csv")
df, err = io.ReadCSV("data.tsv",
    io.WithDelimiter('\t'),
    io.WithNullValue("NA"),
    io.WithWorkers(8),
    io.WithColumns("id", "amount"),
    io.WithFilter(expr.Col("amount").Gte(10.0)),
    io.WithExpectedColumns("id", "name", "amount"),
)
df, err = io.ReadCSV("no_header.csv", io.WithNoHeader())

err = io.WriteCSV(df, "output.csv")
err = io.WriteCSV(df, "output.tsv", io.WithWriteDelimiter('\t'))
err = io.WriteCSV(df, "output.csv.gz")

tsv, err := io.ReadTSV("data.tsv")
psv, err := io.ReadPSV("data.psv")
err = io.WriteTSV(df, "out.tsv")
err = io.WritePSV(df, "out.psv")
```

Each CSV column is inferred independently and in parallel, trying integer, float, bool, and finally string. Empty fields and the configured null token become nulls, and a header row is assumed unless you pass `WithNoHeader`. `WithExpectedColumns` checks the header names in order, `WithColumns` projects columns after reading, and `WithFilter` filters rows after type inference. Paths ending in `.gz` are compressed on write and decompressed on read; on read, gzip magic bytes are also detected regardless of the file extension. Malformed rows, duplicate or empty headers, and wrong column counts return errors.

If you want to pull a CSV in pieces yourself, use `io.NewCSVChunkReader(path, chunkSize, opts...)` or `io.OpenCSVChunks`, read headers with `Headers()`, then call `Next()` until `io.EOF` and finish with `Close()`.

### JSON

JSON input is expected to be an array of objects:

```go
df, err := io.ReadJSON("data.json",
    io.WithWorkers(4),
    io.WithColumns("id", "name"),
    io.WithFilter(expr.Col("id").Gt(10)),
    io.WithExpectedColumns("id", "name", "score"),
)
err = io.WriteJSON(df, "output.json")
err = io.WriteJSONTo(df, writer)
err = io.WriteJSON(df, "output.json.gz")
```

Numbers without a decimal point or exponent are kept as `Int64`; anything with a fractional part or exponent becomes `Float64`. Nulls, booleans, and strings keep their types, and arrays or nested objects are written out as strings (`[1,2]` becomes `"[1,2]"`). `WithExpectedColumns` checks that each named key is present in the parsed schema. `DataFrameFromRecords(records, workers...)` builds a frame from `[]map[string]any` using the same inference rules.

### NDJSON

NDJSON expects one JSON object per line:

```go
df, err := io.ReadNDJSON("data.ndjson",
    io.WithNDJSONWorkers(4),
    io.WithColumns("id", "amount"),
    io.WithFilter(expr.Col("amount").Lt(100.0)),
    io.WithExpectedColumns("id", "amount"),
)
err = io.WriteNDJSON(df, "output.ndjson")
err = io.WriteNDJSONTo(df, writer)
```

Blank lines are skipped. Every non-empty line has to be a JSON object; bad JSON or a top-level value that isn't an object returns an error with the line number. `.gz` paths are compressed automatically, and `WriteNDJSONTo`/`WriteJSONTo` let you write to any `io.Writer`.

### Parquet

Parquet reads take the usual projection and filter options along with batch size, workers, row-group selection, and context support:

```go
df, err := io.ReadParquet("data.parquet",
    io.WithParquetBatchSize(50000),
    io.WithParquetWorkers(4),
    io.WithParquetColumns("id", "amount"),
    io.WithParquetRowGroups(0, 2),
    io.WithFilter(expr.Col("amount").Gte(0.0)),
)
df, err = io.ReadParquetContext(ctx, "data.parquet")
err = io.WriteParquet(df, "output.parquet")
err = io.WriteParquetContext(ctx, df, "output.parquet")
```

You can project columns, pick row groups, filter rows, and cancel a read through a context. Filtering has to read all columns so the expression can be evaluated. `WriteParquet` rejects empty frames. Column projections and row-group indexes are checked and return errors when something is out of range or missing.

### Arrow IPC / Feather

Arrow IPC and Feather share one reader/writer API:

```go
df, err := io.ReadIPC("data.arrow", io.WithColumns("id", "amount"))
err = io.WriteIPC(df, "output.arrow")
df, err = io.ReadArrow("data.arrow")
df, err = io.ReadFeather("data.feather")
err = io.WriteArrow(df, "out.arrow")
err = io.WriteFeather(df, "out.feather")
```

IPC, Arrow, and Feather handle `Float64`, `Int64`, `String`, `Bool`, and `Time` columns, preserving nulls and supporting projection, filters, and expected-column validation.

### SQL Databases

The SQL helpers wrap `database/sql` so you can read a query straight into a frame or write a frame into a table:

```go
df, err := io.ReadSQL(db, "SELECT id, name, score FROM users WHERE score > ?", 10.0)
df, err = io.ReadSQLContext(ctx, db, "SELECT * FROM users")
df, err = io.ReadSQLQueryContext(ctx, queryer, "SELECT * FROM users")

err = io.WriteSQL(db, "users_copy", df)
err = io.WriteSQLContext(ctx, db, "users_copy", df)
```

`ReadSQL` scans result rows into typed series, preserves nulls, and handles standard `database/sql` driver value types. `WriteSQL` creates the destination table if it doesn't exist using a generated `CREATE TABLE IF NOT EXISTS` statement, then inserts rows in batches and binds nulls as SQL `NULL`.

---

## CLI Tool

The `godas` command exposes most of the library for shell scripts and quick one-off exploration.

```
godas [command] [flags]
```

The `--output` flag is global and accepts `table` (the default), `json`, `csv`, or `ndjson` (also spelled `jsonl`). It applies to every command that outputs data.

### Configuration File

Configuration is read from `.godasrc` in the current directory and then from `$HOME/.godasrc`. Lines can be written as `output=json`, `--output json`, `--output=json`, or just `--output`. Blank lines and lines starting with `#` are skipped. Config values only fill in flags you didn't set on the command line, so `--output csv` overrides the file.

### Commands

The available commands are:

| Command | Purpose | Key flags |
|---|---|---|
| `godas load [file]` | Load and display a file | `-f, --format` (`auto`, `csv`, `tsv`, `psv`, `json`, `ndjson`, `parquet`, `ipc`) |
| `godas filter` | Filter rows by condition | `-f, --file`, `-c, --condition`, `-t, --format` |
| `godas group` | Group by columns and aggregate | `-f, --file`, `-b, --by`, `-a, --agg` (repeatable), `-t, --format` |
| `godas stats [column]` | Numeric or categorical column statistics | `-f, --file`, `-t, --format` |
| `godas join` | Join two files | `-l, --left`, `-r, --right`, `-o, --on`, `-y, --type`, `--suffix`, `-t, --format` |
| `godas export` | Convert between formats | `-f, --file`, `-o, --output`, `-t, --format` |
| `godas head [file]` | Show first rows | `-f, --file`, `-n, --rows`, `-t, --format` |
| `godas tail [file]` | Show last rows | `-f, --file`, `-n, --rows`, `-t, --format` |
| `godas describe [file]` | Describe all columns | `-f, --file`, `-t, --format` |
| `godas sample [file]` | Sample rows | `-f, --file`, `-n, --rows`, `--seed`, `-t, --format` |
| `godas sort [file]` | Sort by one or more columns | `-f, --file`, `-b, --by` (`col:asc,col:desc`), `-d, --desc`, `-t, --format` |
| `godas merge [files...]` | Concatenate rows or join on keys | `-o, --on`, `--how` (`inner`, `left`, `right`, `full`), `--suffix`, `-t, --format` |
| `godas diff [left] [right]` | Compare two datasets | `-k, --key`, `-t, --format` |
| `godas plot [file] [column]` | ASCII histogram of a numeric column | `-f, --file`, `-c, --column`, `-b, --bins`, `-w, --width`, `-t, --format` |
| `godas sql [query]` | Run a SQL-style `SELECT` query | `-f, --file`, `-q, --query`, `-t, --format` |
| `godas repl [file]` | Interactive exploration session | `-t, --format` |

### Examples

A quick tour of the commands:

```bash
godas load data.csv --output json
godas filter --file data.csv --condition "salary >= 80 AND dept = 'eng'"
godas filter --file data.csv --condition "name CONTAINS 'li' OR dept = 'sales'" --output csv
godas group --file data.csv --by dept --agg sum:salary --agg mean:salary --agg count:*
godas stats salary --file data.csv
godas join --left people.csv --right jobs.csv --on id --type full --suffix _job --output json
godas export --file data.csv --output data.json --format json
godas export --file data.csv --output data.parquet --format parquet
godas head data.csv -n 5 --output csv
godas tail --file data.csv -n 3
godas describe data.csv --output json
godas sample data.csv -n 20 --seed 42
godas sort data.csv --by dept:asc,salary:desc --output csv
godas merge people.csv jobs.csv --on id --how inner --suffix _job
godas diff old.csv new.csv --key id --output json
godas plot data.csv salary --bins 8 --width 30
godas sql "SELECT dept, SUM(salary) AS total FROM data.csv GROUP BY dept ORDER BY total DESC"
godas repl data.csv
```

### Filter and Aggregation Syntax

Filter conditions accept `=`, `==`, `!=`, `<>`, `>`, `>=`, `<`, `<=`, the logical operators `AND`, `OR`, `NOT`, `&&`, `||`, `!`, parentheses, single- or double-quoted strings, `IS NULL`, `IS NOT NULL`, and `CONTAINS`/`LIKE`. Values are parsed as integers, floats, booleans, nulls, or strings.

Group aggregation specs are written as `function:column` or `function:column:extra`:

| Spec | Meaning |
|---|---|
| `sum:salary`, `mean:salary`, `avg:salary`, `min:salary`, `max:salary`, `std:salary`, `var:salary`, `median:salary`, `product:salary`, `first:name`, `last:name`, `mode:dept`, `argmin:salary`, `argmax:salary` | Column aggregations |
| `count:salary`, `count:*` | Non-null value count or full row count |
| `count_distinct:dept`, `distinct:dept`, `nunique:dept` | Distinct non-null values |
| `quantile:salary:0.25`, `percentile:salary:90` | Quantile with value in `[0,1]` or percentile in `[0,100]` |
| `sumif:salary:salary > 100`, `meanif:salary:active = true`, `countif:*:salary > 100`, `minif:*:...`, `maxif:*:...`, `stdif:*:...`, `varif:*:...` | Conditional aggregation; the third part is a filter condition |

`godas join -y` accepts `inner`, `left`, `right`, `full`/`outer`, `cross`, `semi`, and `anti`.

### SQL Command

Queries follow this shape (each clause except `SELECT` and `FROM` is optional):

```
SELECT select_list
FROM table
WHERE condition
GROUP BY column_list
ORDER BY column [ASC|DESC], ...
LIMIT n
```

`select_list` can use `*`, `table.*`, column names, `AS` aliases, and aggregate calls such as `sum`, `count`, `avg`/`mean`, `min`, `max`, `std`, `var`/`variance`, `median`, `product`, `first`, `last`, `mode`, `argmin`, `argmax`, `count_distinct`/`distinct`, and `quantile(column, q)`. If `FROM` names a file and you didn't pass `--file`, that path is loaded as the input. `WHERE` uses the same parser as `godas filter`. `ORDER BY` can refer to output columns or to source columns that weren't projected, and `LIMIT` is applied after ordering.

### REPL

`godas repl [file]` opens an interactive prompt. The commands it understands are `columns`/`cols`, `count`/`rows`, `head [n]`, `tail [n]`, `describe`, `filter <condition>`, `sort <column> [asc|desc]`, `plot <column> [bins]`, `load <file>`/`:load <file>`, and `exit`/`quit`.

---

## Testing

The test suite is meant to be run with the race detector on, and these are the commands you'll use most:

```bash
make test
make cover
go test -race -v ./dataframe/...
go test -race -v ./io/...
go test -race -v ./join/...
go test -run TestGroupByAggregate ./dataframe/...
```

### Test Coverage by Package

Here's roughly what each package's tests exercise:

| Package | Coverage focus |
|---|---|
| root (`godas`) | Error wrapping, codes, columns/rows, `errors.Is`/`As`, logging |
| `series` | Constructors, coercion, casting, nulls, maps, compare, unique, reductions, windows, ranks, append/clone |
| `dataframe` | CRUD, filtering, sorting, grouping, transforms, expressions, pivot/melt/explode, sampling, casts, property invariants |
| `expr` | Comparisons, literals, column-to-column comparisons, null checks, strings, regex, math, date parts, `When`, errors |
| `agg` | All aggregation kinds, conditional aggregations, aliases, expansion, evaluation, result dtypes, multi-column aggregates |
| `stats` | Descriptive stats, quantiles, missing metrics, covariance/correlation, value counts, histograms, outliers, rolling/ranks |
| `join` | Multi-key, inner/left/right/full/cross/semi/anti, conditions, numeric widening, null keys, suffix collisions, union |
| `io` | CSV/TSV/PSV, gzip, JSON/NDJSON inference and options, IPC/Arrow/Feather, Parquet projection/row groups, SQL wrappers, fuzz seeds |
| `stream` | Chunked sources, transforms, memory limits, progress, concurrent workers, cancellation, panic recovery, CSV/NDJSON output |
| `cmd/godas` | Expression/aggregation/SQL parsers, SQL execution, CLI commands, output formats, `.godasrc`, REPL, export/load |
| `pool` | Float64, string, bool, and int64 buffer pools |

There are fuzz targets for `io.ReadCSV`, `io.ReadJSON`, and `io.ReadNDJSON`. The seed corpus runs with the normal tests, and you can also fuzz a target directly:

```bash
go test ./io -run '^Fuzz' -v
go test ./io -fuzz '^FuzzReadCSV$' -fuzztime=10s
```

---

## Benchmarks

The benchmarks cover CSV reads, expression evaluation, series filtering and sorting, mean/std statistics, inner joins, streaming collection, grouping, filtering plus multi-key sorting, expression columns, and rolling means. Run everything or point `go test` at a single package:

```bash
make bench
go test -bench=. -benchmem ./stats/...
go test -bench=. -benchmem ./series/...
go test -bench=. -benchtime=1x ./...
```

Before opening a patch, these are the usual local checks:

```bash
make lint
make test
make bench
make build
```

---

## Changelog

### 1.1.5

this release is a big one, mostly shaped by actually using godas on messy files instead of tidy demos:

- added the `Time` dtype and made null handling consistent across constructors, coercions, casts, fills, replacements, clipping, mapping, and comparisons
- series gained value transforms and window helpers: `FromValues`, `Coerce`, `Cast`, `FillNull`, `Replace`, `Clip`, `Map`, `Apply`, `Compare`, `Unique`, `Shift`, `Diff`, `CumSum`, `Rolling*`, `Rank`, and `PercentRank`
- expressions now cover arithmetic, math/string/date helpers, `Between`, null checks, string and regex predicates, typed `In`, column-to-column comparisons, and conditional `When(...).Else(...)`
- aggregations picked up variance, quantiles, product, distinct counts, mode, argmin/argmax, and conditional `*If` variants, with multi-column expansion and direct `Evaluate`
- grouped frames gained ordered and rolling groupings, `Ungroup`, `Apply`, context-aware aggregation, and per-group callbacks
- joins were rebuilt around `Run` and `Options`: multi-key, full/right, cross, semi/anti, condition joins, unions, numeric key widening, null-key handling, and suffix collision errors
- io added TSV/PSV helpers, transparent gzip, column and row-group projection, filtered reads, header/key validation, integral JSON/NDJSON inference, non-scalar JSON stringification, IPC/Arrow/Feather support, and SQL read/write wrappers
- streaming now works over CSV, JSON, NDJSON, and Parquet with parallel workers, memory limits via `WithMaxMemory`, progress callbacks, panic recovery, context cancellation, and chunked CSV/NDJSON output
- stats gained missing-value metrics, quantiles, covariance, distributions, outliers, rolling wrappers, ranks, and categorical summaries
- dataframe transforms added `WithExpr(s)`, `Pivot`, `Melt`, `Explode`, `Winsorize`, `Discretize`, `DiscretizeQuantile`, sampling, casts, `FillNA`/`DropNA`, `Replace`, `Clip`, `Apply`/`Map`, and window/rank columns
- added root error helpers (`GodasError`, `NewError`, `Wrap`, `WrapError`, `CodeOf`, `WithColumn`, `WithRow`, `LogError`) and a pile of CLI commands: `head`, `tail`, `describe`, `sample`, `sort`, `merge`, `diff`, `plot`, `sql`, `repl`, plus `--output` formats and `.godasrc`
- tests got property checks, fuzz seeds for CSV/JSON/NDJSON readers, concurrency and race coverage, CLI parser and command tests, and real benchmarks

---

![Godas Logo](repoAssets/godaslogo.png)

<div align="center">

MIT License · © 2026 tc4dy

</div>
