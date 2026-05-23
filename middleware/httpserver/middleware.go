package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"time"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const maxBodyBytes = 65536

type accessLogger interface {
	Access(ctx context.Context, entry elog.AccessLogEntry)
	Fatal(ctx context.Context, logType string, msg string)
}

type responseRecorder struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
	wrote  bool
}

func (r *responseRecorder) WriteHeader(code int) {
	if !r.wrote {
		r.status = code
		r.wrote = true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	if !r.wrote {
		r.status = http.StatusOK
		r.wrote = true
	}
	if r.body.Len() < maxBodyBytes {
		remaining := maxBodyBytes - r.body.Len()
		if len(b) > remaining {
			r.body.Write(b[:remaining])
		} else {
			r.body.Write(b)
		}
	}
	return r.ResponseWriter.Write(b)
}

func Middleware(logger accessLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		loggingHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ctx := r.Context()

			if sid := r.Header.Get("X-Session-ID"); sid != "" {
				ctx = elog.WithSessionID(ctx, sid)
			} else {
				// Generate a new session_id so downstream calls can propagate it
				ctx = elog.WithSessionID(ctx, "")
			}
			r = r.WithContext(ctx)

			var reqBody string
			if r.Body != nil && r.Body != http.NoBody {
				var buf bytes.Buffer
				tee := io.TeeReader(r.Body, &buf)
				data, _ := io.ReadAll(io.LimitReader(tee, maxBodyBytes))
				io.Copy(io.Discard, tee)
				r.Body.Close()
				reqBody = string(data)
				r.Body = io.NopCloser(&buf)
			}

			rec := &responseRecorder{ResponseWriter: w}

			defer func() {
				if rv := recover(); rv != nil {
					msg := fmt.Sprintf("http handler panic: %v\n%s", rv, debug.Stack())
					logPanic(ctx, logger, msg)
					if !rec.wrote {
						ce := &cerrors.CommonError{
							Code:       codes.Internal,
							Message:    fmt.Sprintf("http handler panic: %v", rv),
							Source:     "middleware/httpserver",
							HTTPStatus: http.StatusInternalServerError,
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusInternalServerError)
						json.NewEncoder(w).Encode(ce)
					}
				}
			}()

			next.ServeHTTP(rec, r)

			status := rec.status
			if !rec.wrote {
				status = http.StatusOK
			}

			entry := elog.AccessLogEntry{
				Method:        r.Method,
				Path:          r.URL.Path,
				RequestHeader: flattenHeaders(r.Header),
				RequestParams: queryToMap(r.URL.Query()),
				RequestBody:   reqBody,
				ResponseBody:  rec.body.String(),
				HTTPStatus:    status,
				LatencyMs:     time.Since(start).Milliseconds(),
			}

			if logger != nil {
				logger.Access(ctx, entry)
			}
		})
		// Wrap the logging handler with an OTel server span.
		// The span is created before our logging code runs, so trace_id/span_id
		// are available when we call logger.Access().
		return otelhttp.NewHandler(loggingHandler, "HTTP Server",
			otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
				return r.Method + " " + r.URL.Path
			}),
		)
	}
}

func logPanic(ctx context.Context, logger accessLogger, msg string) {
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

func flattenHeaders(headers http.Header) map[string]string {
	out := make(map[string]string, len(headers))
	for k, vals := range headers {
		out[k] = strings.Join(vals, ",")
	}
	return out
}

func queryToMap(values map[string][]string) map[string]any {
	out := make(map[string]any, len(values))
	for k, vals := range values {
		if len(vals) == 1 {
			out[k] = vals[0]
			continue
		}
		out[k] = vals
	}
	return out
}
