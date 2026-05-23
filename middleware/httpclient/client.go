package httpclient

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type doer interface {
	Do(req *http.Request) (*http.Response, error)
}

type extAPILogger interface {
	ExtAPI(ctx context.Context, extAPI elog.ExtAPILogEntry)
}

type Client struct {
	httpClient doer
	logger     extAPILogger
	apiName    string
}

func New(client doer, logger extAPILogger, apiName string) *Client {
	if client == nil {
		client = http.DefaultClient
	}

	return &Client{
		httpClient: client,
		logger:     logger,
		apiName:    apiName,
	}
}

func (c *Client) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	start := time.Now()

	if req == nil {
		return nil, nil
	}

	// Create a client span for this outbound request.
	tracer := otel.Tracer("middleware/httpclient")
	spanName := req.Method + " " + req.URL.Path
	ctx, span := tracer.Start(ctx, spanName)
	defer span.End()

	// Inject W3C traceparent into the request so the downstream service can
	// continue the trace.
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

	// Propagate session_id to downstream service
	if elog.HasSessionID(ctx) {
		req.Header.Set("X-Session-ID", elog.GetSessionID(ctx))
	}

	reqBody, reqErr := cloneRequestBody(req)
	if req.Context() != ctx {
		req = req.WithContext(ctx)
	}

	resp, err := c.httpClient.Do(req)

	statusCode := 0
	respBody := ""
	if resp != nil {
		statusCode = resp.StatusCode
		respBody, _ = cloneResponseBody(resp)
	}
	if err != nil && respBody == "" {
		respBody = err.Error()
	}

	entry := elog.ExtAPILogEntry{
		APIName:       c.apiName,
		URL:           req.Method + " " + req.URL.Path,
		FullURL:       req.URL.String(),
		RequestHeader: flattenHeaders(req.Header),
		RequestParams: queryToMap(req.URL.Query()),
		RequestBody:   firstNonEmpty(reqBody, reqErr),
		ResponseBody:  respBody,
		HTTPStatus:    statusCode,
		LatencyMs:     time.Since(start).Milliseconds(),
	}

	c.logger.ExtAPI(ctx, entry)
	return resp, err
}

func cloneRequestBody(req *http.Request) (string, string) {
	if req.GetBody != nil {
		bodyReader, err := req.GetBody()
		if err != nil {
			return "", err.Error()
		}
		defer bodyReader.Close()

		data, err := io.ReadAll(bodyReader)
		if err != nil {
			return "", err.Error()
		}
		return string(data), ""
	}

	if req.Body == nil {
		return "", ""
	}

	data, err := io.ReadAll(req.Body)
	if err != nil {
		return "", err.Error()
	}
	req.Body = io.NopCloser(bytes.NewReader(data))
	return string(data), ""
}

func cloneResponseBody(resp *http.Response) (string, string) {
	if resp.Body == nil {
		return "", ""
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err.Error()
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	return string(data), ""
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

func firstNonEmpty(primary, fallback string) string {
	if primary != "" {
		return primary
	}
	return fallback
}
