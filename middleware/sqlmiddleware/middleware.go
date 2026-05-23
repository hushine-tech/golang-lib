package sqlmiddleware

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"runtime/debug"
	"strings"
	"time"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type sqlLogger interface {
	SQL(ctx context.Context, sqlLog elog.SQLLogEntry)
	Fatal(ctx context.Context, logType string, msg string)
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type Middleware struct {
	next   execer
	logger sqlLogger
}

func New(next execer, logger sqlLogger) *Middleware {
	return &Middleware{
		next:   next,
		logger: logger,
	}
}

func (m *Middleware) ExecContext(ctx context.Context, query string, args ...any) (result sql.Result, retErr error) {
	if m.next == nil {
		return nil, nil
	}

	defer func() {
		if rv := recover(); rv != nil {
			msg := fmt.Sprintf("sql panic: %v\n%s", rv, debug.Stack())
			logPanic(ctx, m.logger, msg)
			ce := cerrors.Wrapf(fmt.Errorf("%v", rv), codes.Internal, 500, "sql panic: %v", rv)
			ce.Source = "middleware/sqlmiddleware"
			result = nil
			retErr = ce
		}
	}()

	if !isMutatingStatement(query) {
		return m.next.ExecContext(ctx, query, args...)
	}

	// Create a span for the mutating SQL statement.
	tracer := otel.Tracer("middleware/sql")
	spanName := "SQL " + leadingKeyword(strings.TrimSpace(strings.ToUpper(query)))
	ctx, span := tracer.Start(ctx, spanName)
	span.SetAttributes(
		attribute.String("db.system", "postgresql"),
		attribute.String("db.statement", query),
	)
	defer span.End()

	start := time.Now()
	result, retErr = m.next.ExecContext(ctx, query, args...)
	latency := time.Since(start).Milliseconds()

	rowsAffected := int64(0)
	if result != nil {
		rows, rowsErr := result.RowsAffected()
		if rowsErr == nil {
			rowsAffected = rows
		}
	}

	if m.logger != nil {
		entry := elog.SQLLogEntry{
			Statement:    query,
			RowsAffected: rowsAffected,
			LatencyMs:    latency,
		}
		m.logger.SQL(ctx, entry)
	}

	return result, retErr
}

func logPanic(ctx context.Context, logger sqlLogger, msg string) {
	if logger != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Fprintf(os.Stderr, "[middleware] logger panic during panic handling: %v\n", r)
				}
			}()
			logger.Fatal(ctx, "system", msg)
		}()
		return
	}
	fmt.Fprintf(os.Stderr, "[middleware] %s\n", msg)
}

func isMutatingStatement(query string) bool {
	trimmed := strings.TrimSpace(strings.ToUpper(query))
	if trimmed == "" {
		return false
	}

	keyword := leadingKeyword(trimmed)
	switch keyword {
	case "INSERT", "UPDATE", "DELETE", "UPSERT", "CREATE", "ALTER", "DROP", "TRUNCATE", "REPLACE", "MERGE":
		return true
	default:
		return false
	}
}

func leadingKeyword(upperQuery string) string {
	fields := strings.Fields(upperQuery)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}
