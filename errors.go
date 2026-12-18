package godas

import (
	"errors"
	"fmt"
	"log/slog"
)

type GodasError struct {
	Op     string
	Code   string
	Column string
	Row    int
	Err    error
}

type Error = GodasError

func (e *GodasError) Error() string {
	if e == nil {
		return "<nil>"
	}
	msg := e.Op
	if msg == "" {
		msg = "godas"
	}
	if e.Code != "" {
		msg += "[" + e.Code + "]"
	}
	if e.Column != "" {
		msg += " column=" + e.Column
	}
	if e.Row >= 0 {
		msg += fmt.Sprintf(" row=%d", e.Row)
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *GodasError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *GodasError) Is(target error) bool {
	t, ok := target.(*GodasError)
	if !ok {
		return false
	}
	if t.Code != "" && t.Code != e.Code {
		return false
	}
	if t.Op != "" && t.Op != e.Op {
		return false
	}
	return true
}

func NewError(op, code, message string) *GodasError {
	return &GodasError{Op: op, Code: code, Row: -1, Err: errors.New(message)}
}

func WrapError(op, code string, err error) *GodasError {
	return &GodasError{Op: op, Code: code, Row: -1, Err: err}
}

func Wrap(op, code string, err error) error {
	if err == nil {
		return nil
	}
	return &GodasError{Op: op, Code: code, Row: -1, Err: err}
}

func AsGodasError(err error) (*GodasError, bool) {
	var target *GodasError
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}

func CodeOf(err error) string {
	if e, ok := AsGodasError(err); ok {
		return e.Code
	}
	return ""
}

func WithColumn(e *GodasError, column string) *GodasError {
	if e == nil {
		return nil
	}
	copied := *e
	copied.Column = column
	return &copied
}

func WithRow(e *GodasError, row int) *GodasError {
	if e == nil {
		return nil
	}
	copied := *e
	copied.Row = row
	return &copied
}

func LogError(logger *slog.Logger, err error) {
	if logger == nil || err == nil {
		return
	}
	if ge, ok := AsGodasError(err); ok {
		attrs := []any{"op", ge.Op, "code", ge.Code}
		if ge.Column != "" {
			attrs = append(attrs, "column", ge.Column)
		}
		if ge.Row >= 0 {
			attrs = append(attrs, "row", ge.Row)
		}
		logger.Error(ge.Error(), attrs...)
		return
	}
	logger.Error(err.Error())
}
