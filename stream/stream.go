package stream

import (
	"context"
	"errors"
	"fmt"
	stdio "io"
	"runtime"
	"sync"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/io"
	"github.com/tc4dy/godas/series"
)

type PipeFunc func(*dataframe.DataFrame) (*dataframe.DataFrame, error)

type FlatPipeFunc func(*dataframe.DataFrame) ([]*dataframe.DataFrame, error)

type Progress struct {
	Chunks int64
	Rows   int64
	Bytes  int64
	Done   bool
}

type sourceKind int

const (
	csvSourceKind sourceKind = iota
	jsonSourceKind
	ndjsonSourceKind
	parquetSourceKind
)

type Stream struct {
	kind        sourceKind
	path        string
	readOpts    []io.Option
	chunkSize   int
	pipes       []PipeFunc
	flatPipes   []FlatPipeFunc
	memoryLimit int64
	progress    func(Progress)
	progressMu  sync.Mutex
	workers     int
}

type InterruptError struct {
	Err error
}

func (e *InterruptError) Error() string {
	return fmt.Sprintf("godas stream: %v", e.Err)
}

func (e *InterruptError) Unwrap() error {
	return e.Err
}

func FromCSV(path string, opts ...io.CSVOption) *Stream {
	copied := make([]io.Option, len(opts))
	copy(copied, opts)
	return &Stream{
		kind:      csvSourceKind,
		path:      path,
		readOpts:  copied,
		chunkSize: 10000,
		workers:   1,
	}
}

func FromJSON(path string, opts ...io.JSONOption) *Stream {
	copied := make([]io.Option, len(opts))
	copy(copied, opts)
	return &Stream{
		kind:      jsonSourceKind,
		path:      path,
		readOpts:  copied,
		chunkSize: 10000,
		workers:   1,
	}
}

func FromNDJSON(path string, opts ...io.NDJSONOption) *Stream {
	copied := make([]io.Option, len(opts))
	copy(copied, opts)
	return &Stream{
		kind:      ndjsonSourceKind,
		path:      path,
		readOpts:  copied,
		chunkSize: 10000,
		workers:   1,
	}
}

func FromParquet(path string, opts ...io.ParquetOption) *Stream {
	copied := make([]io.Option, len(opts))
	copy(copied, opts)
	return &Stream{
		kind:      parquetSourceKind,
		path:      path,
		readOpts:  copied,
		chunkSize: 10000,
		workers:   1,
	}
}

func (s *Stream) Chunk(size int) *Stream {
	if s == nil {
		return nil
	}
	if size > 0 {
		s.chunkSize = size
	}
	return s
}

func (s *Stream) Workers(n int) *Stream {
	if s == nil {
		return nil
	}
	if n > 0 {
		s.workers = n
	}
	return s
}

func (s *Stream) WithMaxMemory(bytes int64) *Stream {
	if s == nil {
		return nil
	}
	if bytes > 0 {
		s.memoryLimit = bytes
	}
	return s
}

func (s *Stream) WithProgress(fn func(Progress)) *Stream {
	if s == nil {
		return nil
	}
	s.progress = fn
	return s
}

func (s *Stream) Pipe(fn PipeFunc) *Stream {
	if s == nil {
		return nil
	}
	if fn != nil {
		s.pipes = append(s.pipes, fn)
	}
	return s
}

func (s *Stream) Map(fn PipeFunc) *Stream {
	return s.Pipe(fn)
}

func (s *Stream) Filter(pred expr.Expr) *Stream {
	if pred == nil {
		return s
	}
	return s.Pipe(Filter(pred))
}

func (s *Stream) FlatMap(fn FlatPipeFunc) *Stream {
	if s == nil {
		return nil
	}
	if fn != nil {
		s.flatPipes = append(s.flatPipes, fn)
	}
	return s
}

func Func(fn func(*dataframe.DataFrame) (*dataframe.DataFrame, error)) PipeFunc {
	return fn
}

func Map(fn func(*dataframe.DataFrame) (*dataframe.DataFrame, error)) PipeFunc {
	return fn
}

func Filter(pred expr.Expr) PipeFunc {
	return func(df *dataframe.DataFrame) (*dataframe.DataFrame, error) {
		if pred == nil {
			return df, nil
		}
		return df.Filter(pred)
	}
}

func FlatMap(fn func(*dataframe.DataFrame) ([]*dataframe.DataFrame, error)) FlatPipeFunc {
	return fn
}

func RowMap(fn func(map[string]any) (map[string]any, error)) PipeFunc {
	return func(df *dataframe.DataFrame) (*dataframe.DataFrame, error) {
		return mapDataFrameRows(df, fn)
	}
}

func estimateBytes(df *dataframe.DataFrame) int64 {
	if df == nil {
		return 0
	}
	var total int64
	for _, name := range df.ColumnNames() {
		s := df.MustCol(name)
		total += int64(s.Len()) * int64(16)
		if s.DType() == series.String {
			for i := 0; i < s.Len(); i++ {
				if v, ok := s.GetString(i); ok {
					total += int64(len(v))
				}
			}
		}
	}
	return total
}

func splitChunks(df *dataframe.DataFrame, chunkSize int) []*dataframe.DataFrame {
	if df == nil || df.NRows() == 0 {
		return nil
	}
	if chunkSize < 1 {
		chunkSize = 10000
	}
	out := make([]*dataframe.DataFrame, 0, (df.NRows()+chunkSize-1)/chunkSize)
	for start := 0; start < df.NRows(); start += chunkSize {
		end := start + chunkSize
		if end > df.NRows() {
			end = df.NRows()
		}
		part, err := df.Slice(start, end)
		if err != nil {
			continue
		}
		out = append(out, part)
	}
	return out
}

func (s *Stream) rawChunks(ctx context.Context) (<-chan *dataframe.DataFrame, <-chan error) {
	out := make(chan *dataframe.DataFrame, 2)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		if s == nil {
			errs <- fmt.Errorf("godas stream: nil stream")
			return
		}
		chunkSize := s.chunkSize
		if chunkSize < 1 {
			chunkSize = 10000
		}
		if s.kind == csvSourceKind {
			rdr, err := io.NewCSVChunkReader(s.path, chunkSize, s.readOpts...)
			if err != nil {
				errs <- err
				return
			}
			defer rdr.Close()
			for {
				if err := ctx.Err(); err != nil {
					errs <- err
					return
				}
				chunk, err := rdr.Next()
				if err != nil {
					if errors.Is(err, stdio.EOF) {
						return
					}
					errs <- err
					return
				}
				select {
				case out <- chunk:
				case <-ctx.Done():
					errs <- ctx.Err()
					return
				}
			}
		}
		var df *dataframe.DataFrame
		var err error
		switch s.kind {
		case jsonSourceKind:
			df, err = io.ReadJSON(s.path, s.readOpts...)
		case ndjsonSourceKind:
			df, err = io.ReadNDJSON(s.path, s.readOpts...)
		case parquetSourceKind:
			df, err = io.ReadParquet(s.path, s.readOpts...)
		default:
			errs <- fmt.Errorf("godas stream: unsupported source")
			return
		}
		if err != nil {
			errs <- err
			return
		}
		for _, chunk := range splitChunks(df, chunkSize) {
			if err := ctx.Err(); err != nil {
				errs <- err
				return
			}
			select {
			case out <- chunk:
			case <-ctx.Done():
				errs <- ctx.Err()
				return
			}
		}
	}()
	return out, errs
}

func (s *Stream) processedChunks(ctx context.Context) (<-chan *dataframe.DataFrame, <-chan error) {
	raw, rawErrs := s.rawChunks(ctx)
	out := make(chan *dataframe.DataFrame, 2)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		for chunk := range raw {
			if err := ctx.Err(); err != nil {
				errs <- err
				close(errs)
				return
			}
			cur := []*dataframe.DataFrame{chunk}
			for _, fn := range s.pipes {
				next := make([]*dataframe.DataFrame, 0, len(cur))
				for _, part := range cur {
					if err := ctx.Err(); err != nil {
						errs <- err
						close(errs)
						return
					}
					res, err := safePipe(fn, part)
					if err != nil {
						errs <- err
						close(errs)
						return
					}
					if res != nil {
						next = append(next, res)
					}
				}
				cur = next
				if len(cur) == 0 {
					break
				}
			}
			for _, fn := range s.flatPipes {
				next := make([]*dataframe.DataFrame, 0, len(cur))
				for _, part := range cur {
					res, err := safeFlatPipe(fn, part)
					if err != nil {
						errs <- err
						close(errs)
						return
					}
					for _, p := range res {
						if p != nil {
							next = append(next, p)
						}
					}
				}
				cur = next
				if len(cur) == 0 {
					break
				}
			}
			for _, part := range cur {
				select {
				case out <- part:
				case <-ctx.Done():
					errs <- ctx.Err()
					close(errs)
					return
				}
			}
		}
		if err, ok := <-rawErrs; ok && err != nil {
			errs <- err
		}
		close(errs)
	}()
	return out, errs
}

func safePipe(fn PipeFunc, df *dataframe.DataFrame) (res *dataframe.DataFrame, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("godas stream: pipe panic: %v", r)
		}
	}()
	if fn == nil {
		return df, nil
	}
	out, err := fn(df)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	return out, nil
}

func safeFlatPipe(fn FlatPipeFunc, df *dataframe.DataFrame) (res []*dataframe.DataFrame, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("godas stream: flatmap panic: %v", r)
		}
	}()
	if fn == nil {
		return []*dataframe.DataFrame{df}, nil
	}
	return fn(df)
}

func (s *Stream) ForEachContext(ctx context.Context, fn func(*dataframe.DataFrame) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return fmt.Errorf("godas stream: nil stream")
	}
	if fn == nil {
		return fmt.Errorf("godas stream: nil callback")
	}
	if s.workers > 1 {
		return s.forEachConcurrent(ctx, fn)
	}
	chunks, errs := s.processedChunks(ctx)
	var progress Progress
	for chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.memoryLimit > 0 && estimateBytes(chunk) > s.memoryLimit {
			return &InterruptError{Err: fmt.Errorf("chunk of %d rows exceeds memory limit %d bytes", chunk.NRows(), s.memoryLimit)}
		}
		if err := fn(chunk); err != nil {
			return err
		}
		progress.Chunks++
		progress.Rows += int64(chunk.NRows())
		progress.Bytes += estimateBytes(chunk)
		if s.progress != nil {
			s.progress(progress)
		}
	}
	if err, ok := <-errs; ok && err != nil {
		return err
	}
	progress.Done = true
	if s.progress != nil {
		s.progress(progress)
	}
	return nil
}

func (s *Stream) forEachConcurrent(ctx context.Context, fn func(*dataframe.DataFrame) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	chunks, errs := s.processedChunks(runCtx)
	workers := s.workers
	if workers < 1 {
		workers = runtime.GOMAXPROCS(0)
	}
	sem := make(chan struct{}, workers)
	var mu sync.Mutex
	var progress Progress
	var wg sync.WaitGroup
	report := func(p Progress) {
		if s.progress == nil {
			return
		}
		s.progressMu.Lock()
		defer s.progressMu.Unlock()
		s.progress(p)
	}
	var firstErr error
	setErr := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}
consume:
	for chunk := range chunks {
		if err := ctx.Err(); err != nil {
			setErr(err)
			break
		}
		if s.memoryLimit > 0 && estimateBytes(chunk) > s.memoryLimit {
			setErr(&InterruptError{Err: fmt.Errorf("chunk of %d rows exceeds memory limit %d bytes", chunk.NRows(), s.memoryLimit)})
			break
		}
		select {
		case sem <- struct{}{}:
		case <-runCtx.Done():
			break consume
		}
		c := chunk
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(c); err != nil {
				setErr(err)
				return
			}
			mu.Lock()
			progress.Chunks++
			progress.Rows += int64(c.NRows())
			progress.Bytes += estimateBytes(c)
			snap := progress
			mu.Unlock()
			report(snap)
		}()
	}
	wg.Wait()
	mu.Lock()
	err := firstErr
	final := progress
	mu.Unlock()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err, ok := <-errs; ok && err != nil {
		if runCtx.Err() != nil && firstErr == nil {
			return err
		}
		return err
	}
	final.Done = true
	report(final)
	return nil
}

func (s *Stream) ForEach(fn func(*dataframe.DataFrame) error) error {
	return s.ForEachContext(context.Background(), fn)
}

func (s *Stream) Sink(fn func(*dataframe.DataFrame) error) error {
	return s.ForEach(fn)
}

func (s *Stream) SinkContext(ctx context.Context, fn func(*dataframe.DataFrame) error) error {
	return s.ForEachContext(ctx, fn)
}

func (s *Stream) CollectContext(ctx context.Context) (*dataframe.DataFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return nil, fmt.Errorf("godas stream: nil stream")
	}
	var acc *dataframe.DataFrame
	chunks, errs := s.processedChunks(ctx)
	var progress Progress
	for chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if acc == nil {
			acc = chunk
		} else {
			joined, err := acc.Append(chunk)
			if err != nil {
				return nil, err
			}
			acc = joined
		}
		progress.Chunks++
		progress.Rows += int64(chunk.NRows())
		progress.Bytes += estimateBytes(chunk)
		if s.progress != nil {
			s.progress(progress)
		}
		if s.memoryLimit > 0 && estimateBytes(acc) > s.memoryLimit {
			return nil, &InterruptError{Err: fmt.Errorf("stream buffer exceeded memory limit %d bytes", s.memoryLimit)}
		}
	}
	if err, ok := <-errs; ok && err != nil {
		return nil, err
	}
	progress.Done = true
	if s.progress != nil {
		s.progress(progress)
	}
	if acc == nil {
		empty, err := dataframe.New()
		if err != nil {
			return nil, err
		}
		return empty, nil
	}
	return acc, nil
}

func (s *Stream) Collect() (*dataframe.DataFrame, error) {
	return s.CollectContext(context.Background())
}

func (s *Stream) Close() error {
	return nil
}
