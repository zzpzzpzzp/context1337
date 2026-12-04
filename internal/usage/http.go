package usage

import (
	"context"
	"net"
	"net/http"
	"strings"
	"time"
)

type collectorContextKey struct{}

// RequestMeta carries transport-level facts the tool layer cannot see: the MCP
// tool handler only receives the Go context, not the *http.Request.
type RequestMeta struct {
	SessionID    string
	ClientFamily string
	RemoteAddr   string
	ToolMode     string
}

type requestMetaKey struct{}

func RequestMetaFromContext(ctx context.Context) RequestMeta {
	meta, _ := ctx.Value(requestMetaKey{}).(RequestMeta)
	return meta
}

func (c *Collector) WrapMCP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		writer := &responseWriter{ResponseWriter: w}
		c.beginHTTPRequest()
		defer func() {
			statusCode := writer.statusCode
			if statusCode == 0 {
				statusCode = http.StatusOK
			}
			c.finishHTTPRequest(statusCode, normalizeClientFamily(r.UserAgent()), time.Since(start), writer.bytesWritten)
		}()
		meta := RequestMeta{
			SessionID:    r.Header.Get("Mcp-Session-Id"),
			ClientFamily: normalizeClientFamily(r.UserAgent()),
			RemoteAddr:   remoteHost(r.RemoteAddr),
			ToolMode:     r.Header.Get("X-Tool-Mode"),
		}
		requestContext := context.WithValue(r.Context(), collectorContextKey{}, c)
		requestContext = context.WithValue(requestContext, requestMetaKey{}, meta)
		next.ServeHTTP(writer, r.WithContext(requestContext))
	})
}

func remoteHost(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

// ClientFamily is the exported form of normalizeClientFamily for callers that
// only have a raw User-Agent string (e.g. the call-history recorder).
func ClientFamily(userAgent string) string { return normalizeClientFamily(userAgent) }

func FromContext(ctx context.Context) *Collector {
	collector, _ := ctx.Value(collectorContextKey{}).(*Collector)
	return collector
}

type responseWriter struct {
	http.ResponseWriter
	statusCode   int
	bytesWritten int
}

func (w *responseWriter) WriteHeader(statusCode int) {
	if w.statusCode != 0 {
		return
	}
	w.statusCode = statusCode
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *responseWriter) Write(data []byte) (int, error) {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}
	written, err := w.ResponseWriter.Write(data)
	w.bytesWritten += written
	return written, err
}

func (w *responseWriter) Flush() {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func normalizeClientFamily(userAgent string) string {
	normalized := strings.ToLower(userAgent)
	switch {
	case strings.Contains(normalized, "pojun-agent"):
		return "pojun-agent"
	case strings.Contains(normalized, "codex"):
		return "codex"
	case strings.Contains(normalized, "claude"):
		return "claude"
	case strings.Contains(normalized, "python"):
		return "python"
	default:
		return "other"
	}
}
