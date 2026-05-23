package wsclient

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/gorilla/websocket"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type wsLogger interface {
	WebSocket(ctx context.Context, ws elog.WebSocketLogEntry)
}

type wsConn interface {
	ReadMessage() (int, []byte, error)
	WriteMessage(messageType int, data []byte) error
	SetReadDeadline(t time.Time) error
	SetPongHandler(h func(appData string) error)
	Close() error
}

type wsDialer interface {
	DialContext(ctx context.Context, urlStr string, requestHeader http.Header) (*websocket.Conn, *http.Response, error)
}

type Client struct {
	dialer wsDialer
	logger wsLogger

	conn    wsConn
	url     string
	fullURL string
}

func New(dialer wsDialer, logger wsLogger) *Client {
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	return &Client{
		dialer: dialer,
		logger: logger,
	}
}

func (c *Client) Connect(ctx context.Context, targetURL string, header http.Header) error {
	tracer := otel.Tracer("middleware/wsclient")
	ctx, span := tracer.Start(ctx, "WS Connect")
	span.SetAttributes(attribute.String("url", targetURL))
	defer span.End()

	start := time.Now()

	if c.conn != nil {
		_ = c.conn.Close()
		c.log(ctx, targetURL, "reconnect", "outbound", "", 0)
	}

	conn, _, err := c.dialer.DialContext(ctx, targetURL, header)
	if err != nil {
		c.log(ctx, targetURL, "connect_error", "outbound", err.Error(), time.Since(start).Milliseconds())
		return err
	}

	c.conn = conn
	c.fullURL = targetURL
	c.url = methodAndPath(targetURL)
	c.log(ctx, targetURL, "connect", "outbound", "", time.Since(start).Milliseconds())
	return nil
}

func (c *Client) Send(ctx context.Context, eventType string, payload []byte) error {
	if c.conn == nil {
		return websocket.ErrCloseSent
	}

	tracer := otel.Tracer("middleware/wsclient")
	_, span := tracer.Start(ctx, "WS Send")
	span.SetAttributes(
		attribute.String("url", c.fullURL),
		attribute.String("event_type", withDefaultEvent(eventType, "send")),
	)
	defer span.End()

	start := time.Now()
	err := c.conn.WriteMessage(websocket.TextMessage, payload)
	if err != nil {
		c.log(ctx, c.fullURL, withDefaultEvent(eventType, "send_error"), "send", err.Error(), time.Since(start).Milliseconds())
		return err
	}

	c.log(ctx, c.fullURL, withDefaultEvent(eventType, "send"), "send", string(payload), time.Since(start).Milliseconds())
	return nil
}

func (c *Client) Recv(ctx context.Context, eventType string) (int, []byte, error) {
	if c.conn == nil {
		return 0, nil, websocket.ErrCloseSent
	}

	tracer := otel.Tracer("middleware/wsclient")
	_, span := tracer.Start(ctx, "WS Recv")
	span.SetAttributes(
		attribute.String("url", c.fullURL),
		attribute.String("event_type", withDefaultEvent(eventType, "recv")),
	)
	defer span.End()

	start := time.Now()
	msgType, payload, err := c.conn.ReadMessage()
	if err != nil {
		c.log(ctx, c.fullURL, withDefaultEvent(eventType, "recv_error"), "recv", err.Error(), time.Since(start).Milliseconds())
		return 0, nil, err
	}

	c.log(ctx, c.fullURL, withDefaultEvent(eventType, "recv"), "recv", string(payload), time.Since(start).Milliseconds())
	return msgType, payload, nil
}

func (c *Client) Close(ctx context.Context) error {
	if c.conn == nil {
		return nil
	}

	err := c.conn.Close()
	if err != nil {
		c.log(ctx, c.fullURL, "close_error", "outbound", err.Error(), 0)
		return err
	}

	c.log(ctx, c.fullURL, "close", "outbound", "", 0)
	c.conn = nil
	return nil
}

func (c *Client) SetReadDeadline(t time.Time) error {
	if c.conn == nil {
		return websocket.ErrCloseSent
	}
	return c.conn.SetReadDeadline(t)
}

func (c *Client) SetPongHandler(h func(appData string) error) {
	if c.conn == nil {
		return
	}
	c.conn.SetPongHandler(h)
}

func (c *Client) log(ctx context.Context, targetURL, eventType, direction, frame string, latencyMs int64) {
	if c.logger == nil {
		return
	}

	pathValue := c.url
	if pathValue == "" {
		pathValue = methodAndPath(targetURL)
	}

	fullURL := c.fullURL
	if fullURL == "" {
		fullURL = targetURL
	}

	c.logger.WebSocket(ctx, elog.WebSocketLogEntry{
		URL:       pathValue,
		FullURL:   fullURL,
		EventType: eventType,
		Direction: direction,
		Frame:     frame,
		LatencyMs: latencyMs,
	})
}

func methodAndPath(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "GET /"
	}
	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}
	return "GET " + path
}

func withDefaultEvent(eventType, fallback string) string {
	if eventType == "" {
		return fallback
	}
	return eventType
}
