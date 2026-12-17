package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/jmoiron/sqlx"
)

func pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}
func nowMs() int64                { return time.Now().UnixMilli() }
func toUnixMs(t time.Time) int64  { return pick(t.IsZero(), 0, t.UnixMilli()) }
func tsOrNow(t time.Time) int64   { return cmp.Or(toUnixMs(t), nowMs()) }
func defaultLimit(n, def int) int { return cmp.Or(max(n, 0), def) }
func mustJSON(v any) string       { b, _ := json.Marshal(v); return string(b) }
func optClause(cond bool, clause string, val any, args *[]any) string {
	if cond {
		*args = append(*args, val)
		return clause
	}
	return ""
}
func withTx(ctx context.Context, db *sqlx.DB, fn func(*sqlx.Tx) error) error {
	tx, err := db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err = fn(tx); err == nil {
		err = tx.Commit()
	}
	return err
}
func (s *Store) exec(ctx context.Context, q string, args ...any) error {
	_, err := s.writeDB.ExecContext(ctx, q, args...)
	return err
}
func execRes(ctx context.Context, e sqlx.ExecerContext, fn func(sql.Result) (int64, error), q string, args ...any) (int64, error) {
	res, err := e.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return fn(res)
}
func execInsertID(ctx context.Context, e sqlx.ExecerContext, q string, args ...any) (int64, error) {
	return execRes(ctx, e, sql.Result.LastInsertId, q, args...)
}
func execRowsAffected(ctx context.Context, e sqlx.ExecerContext, q string, args ...any) (int64, error) {
	return execRes(ctx, e, sql.Result.RowsAffected, q, args...)
}
func queryScalar[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (v T, err error) {
	return v, sqlx.GetContext(ctx, q, &v, query, args...)
}
func queryScalarOrZero[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (v T, err error) {
	if err = sqlx.GetContext(ctx, q, &v, query, args...); errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return v, err
}
func queryNullableTime(ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (time.Time, bool, error) {
	ms, err := queryScalar[sql.NullInt64](ctx, q, query, args...)
	ok := err == nil && ms.Valid && ms.Int64 > 0
	return pick(ok, time.UnixMilli(ms.Int64), time.Time{}), ok, err
}
func queryCol[T any](ctx context.Context, db *sqlx.DB, query string, args ...any) (out []T, err error) {
	return out, db.SelectContext(ctx, &out, query, args...)
}
func queryMap[K comparable, V any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (map[K]V, error) {
	out := make(map[K]V)
	_, err := streamRows(ctx, q, func(r kvRow[K, V]) bool { out[r.K] = r.V; return true }, query, args...)
	return out, err
}

var timeType, bytesType = reflect.TypeFor[time.Time](), reflect.TypeFor[[]byte]()
var fieldMapCache sync.Map

type (
	kvRow[K comparable, V any] struct {
		K K `db:"k"`
		V V `db:"v"`
	}
	scanFunc func(any)
)

func (f scanFunc) Scan(src any) error { f(src); return nil }
func structFields(t reflect.Type) map[string][]int {
	if m, ok := fieldMapCache.Load(t); ok {
		return m.(map[string][]int)
	}
	m := make(map[string][]int)
	var walk func(reflect.Type, []int)
	walk = func(rt reflect.Type, prefix []int) {
		for i := range rt.NumField() {
			if f := rt.Field(i); f.IsExported() {
				idx := append(slices.Clone(prefix), i)
				if f.Type.Kind() == reflect.Struct && f.Type != timeType {
					walk(f.Type, idx)
				} else {
					j, _, _ := strings.Cut(f.Tag.Get("json"), ",")
					if name := cmp.Or(f.Tag.Get("db"), j); name != "" && name != "-" && m[name] == nil {
						m[name] = idx
					}
				}
			}
		}
	}
	walk(t, nil)
	fieldMapCache.Store(t, m)
	return m
}

func bindDest(fv reflect.Value) any {
	ptr := fv.Addr().Interface()
	switch {
	case fv.Type() == timeType:
		return scanFunc(func(src any) {
			if v, ok := src.(int64); ok && v > 0 {
				*ptr.(*time.Time) = time.UnixMilli(v)
			}
		})
	case fv.Kind() == reflect.String:
		return scanFunc(func(src any) {
			switch v := src.(type) {
			case string:
				fv.SetString(v)
			case []byte:
				fv.SetString(string(v))
			}
		})
	case fv.Kind() == reflect.Slice && fv.Type() != bytesType:
		return scanFunc(func(src any) {
			if b := rawBytesReadOnly(src); len(b) > 0 {
				_ = json.Unmarshal(b, ptr)
			}
		})
	}
	return ptr
}
func rawBytesReadOnly(src any) []byte {
	switch v := src.(type) {
	case []byte:
		return v
	case string:
		if len(v) == 0 {
			return nil
		}
		return unsafe.Slice(unsafe.StringData(v), len(v))
	}
	return nil
}
func streamRows[T any](ctx context.Context, q sqlx.QueryerContext, fn func(T) bool, query string, args ...any) (n int, err error) {
	if strings.Contains(query, "IN (?)") {
		if query, args, err = sqlx.In(query, args...); err != nil {
			return 0, err
		}
	}
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	var v, zero T
	t := reflect.TypeFor[T]()
	fmap, rv, dests := structFields(t), reflect.ValueOf(&v).Elem(), make([]any, len(cols))
	for i, c := range cols {
		if idx, ok := fmap[c]; ok {
			dests[i] = bindDest(rv.FieldByIndex(idx))
		} else {
			return 0, fmt.Errorf("store: unmapped column %q for %s", c, t)
		}
	}
	for rows.Next() {
		v = zero
		if err = rows.Scan(dests...); err != nil {
			return n, err
		}
		if n++; !fn(v) {
			break
		}
	}
	return n, rows.Err()
}
func selectAll[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (out []T, err error) {
	_, err = streamRows(ctx, q, func(v T) bool { out = append(out, v); return true }, query, args...)
	return out, err
}
func selectOne[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (out T, err error) {
	if n, err := streamRows(ctx, q, func(v T) bool { out = v; return false }, query, args...); err != nil || n == 0 {
		return out, cmp.Or(err, sql.ErrNoRows)
	}
	return out, nil
}
func selectOnePtr[T any](ctx context.Context, q sqlx.QueryerContext, query string, args ...any) (*T, error) {
	v, err := selectOne[T](ctx, q, query, args...)
	return pick(err == nil, &v, nil), err
}
