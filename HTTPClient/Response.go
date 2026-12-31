package httpclient

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// Response es una respuesta HTTP materializada y autocontenida.
// BodyBytes pertenece al buffer pooled: usar Release al terminar.
type Response struct {
	StatusCode    int
	Proto         string
	Headers       http.Header
	BodyBytes     []byte
	ContentLength int64
	Truncated     bool
	Complete      bool
	FinalURL      string
	Duration      time.Duration
	Err           error

	poolBuf       *bytes.Buffer
	processOnce   sync.Once
	decompressed  bool
	decompressErr error
}

func newResponseFromHTTP(resp *http.Response, req *http.Request, body []byte, truncated bool, elapsed time.Duration, maxBody int64) *Response {
	out := &Response{
		StatusCode:    resp.StatusCode,
		Proto:         resp.Proto,
		Headers:       resp.Header.Clone(),
		BodyBytes:     body,
		ContentLength: resp.ContentLength,
		Truncated:     truncated,
		Complete:      !truncated,
		Duration:      elapsed,
	}
	if resp.Request != nil && resp.Request.URL != nil {
		out.FinalURL = resp.Request.URL.String()
	} else if req != nil && req.URL != nil {
		out.FinalURL = req.URL.String()
	}
	return out
}

func (r *Response) Release() {
	if r == nil || r.poolBuf == nil {
		return
	}
	parametros.PutBuffer(r.poolBuf)
	r.poolBuf = nil
	r.BodyBytes = nil
}

func (r *Response) PreserveBodyForError() {
	if r == nil || r.poolBuf == nil {
		return
	}
	if len(r.BodyBytes) > 0 {
		safe := make([]byte, len(r.BodyBytes))
		copy(safe, r.BodyBytes)
		r.BodyBytes = safe
	} else {
		r.BodyBytes = nil
	}
	parametros.PutBuffer(r.poolBuf)
	r.poolBuf = nil
}

func (r *Response) IsSuccess() bool     { return r != nil && r.StatusCode >= 200 && r.StatusCode < 300 }
func (r *Response) IsRedirect() bool    { return r != nil && r.StatusCode >= 300 && r.StatusCode < 400 }
func (r *Response) IsClientError() bool { return r != nil && r.StatusCode >= 400 && r.StatusCode < 500 }
func (r *Response) IsServerError() bool { return r != nil && r.StatusCode >= 500 }
func (r *Response) IsRateLimited() bool {
	return r != nil && r.StatusCode == http.StatusTooManyRequests
}
func (r *Response) IsForbidden() bool { return r != nil && r.StatusCode == http.StatusForbidden }
func (r *Response) HasStatusCode(codes ...int) bool {
	if r == nil {
		return false
	}
	for _, code := range codes {
		if r.StatusCode == code {
			return true
		}
	}
	return false
}

func (r *Response) HeaderValue(name string) string {
	if r == nil || r.Headers == nil {
		return ""
	}
	return r.Headers.Get(name)
}
func (r *Response) ContentType() string     { return r.HeaderValue("Content-Type") }
func (r *Response) ContentEncoding() string { return r.HeaderValue("Content-Encoding") }
func (r *Response) GetStatusText() string   { return http.StatusText(r.StatusCode) }
func (r *Response) String() string          { return string(r.Bytes()) }
func (r *Response) Bytes() []byte {
	if r == nil {
		return nil
	}
	return r.BodyBytes
}
func (r *Response) GetSize() int {
	if r == nil {
		return 0
	}
	return len(r.BodyBytes)
}
func (r *Response) IsHTML() bool {
	return strings.Contains(strings.ToLower(r.ContentType()), "text/html")
}
func (r *Response) IsJSON() bool {
	return strings.Contains(strings.ToLower(r.ContentType()), "application/json")
}
func (r *Response) ContainsText(text string) bool {
	return r != nil && text != "" && bytes.Contains(r.BodyBytes, []byte(text))
}
func (r *Response) ContainsAnyText(texts ...string) bool {
	for _, text := range texts {
		if r.ContainsText(text) {
			return true
		}
	}
	return false
}
func (r *Response) ContainsAllText(texts ...string) bool {
	if r == nil || len(r.BodyBytes) == 0 {
		return false
	}
	for _, text := range texts {
		if text == "" || !bytes.Contains(r.BodyBytes, []byte(text)) {
			return false
		}
	}
	return true
}
func (r *Response) ContainsTextIgnoreCase(text string) bool {
	return r != nil && text != "" && containsBytesFold(r.BodyBytes, text)
}
func (r *Response) CountOccurrences(text string) int {
	if r == nil || text == "" {
		return 0
	}
	return bytes.Count(r.BodyBytes, []byte(text))
}
func (r *Response) JSONUnmarshal(dest any) error {
	if r == nil || len(r.BodyBytes) == 0 {
		return parametros.ErrEmptyResponseBody
	}
	return json.Unmarshal(r.BodyBytes, dest)
}
func (r *Response) JSONPretty() (string, error) {
	if r == nil || len(r.BodyBytes) == 0 {
		return "", parametros.ErrEmptyResponseBody
	}
	var value any
	if err := json.Unmarshal(r.BodyBytes, &value); err != nil {
		return "", fmt.Errorf("response: JSON invÃ¡lido: %w", err)
	}
	pretty, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return "", err
	}
	return string(pretty), nil
}
func (r *Response) SaveToFile(filename string) error {
	if r == nil || len(r.BodyBytes) == 0 {
		return parametros.ErrEmptyResponseBody
	}
	if filename == "" {
		return errors.New("response: filename vacÃ­o")
	}
	return os.WriteFile(filename, r.BodyBytes, 0644)
}

// RetryAfter interpreta Retry-After en segundos o HTTP-date.
func (r *Response) RetryAfter() time.Duration {
	if r == nil {
		return 0
	}
	value := strings.TrimSpace(r.HeaderValue("Retry-After"))
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if parsed, err := http.ParseTime(value); err == nil {
		if wait := time.Until(parsed); wait > 0 {
			return wait
		}
	}
	return 0
}

// DecompressIfNeeded descomprime gzip/deflate si el transporte no lo hizo.
// Brotli no se soporta porque solo se permiten dependencias stdlib.
func (r *Response) DecompressIfNeeded() error {
	if r == nil {
		return nil
	}
	r.processOnce.Do(func() {
		if len(r.BodyBytes) == 0 {
			return
		}
		r.decompressErr = r.decompress()
	})
	return r.decompressErr
}

func (r *Response) decompress() error {
	encoding := strings.ToLower(r.ContentEncoding())
	if encoding == "" || (!strings.Contains(encoding, "gzip") && !strings.Contains(encoding, "deflate")) {
		r.decompressed = true
		return nil
	}
	var reader io.Reader
	if strings.Contains(encoding, "gzip") {
		if len(r.BodyBytes) < 2 || r.BodyBytes[0] != 0x1f || r.BodyBytes[1] != 0x8b {
			r.decompressed = true
			return nil
		}
		gz, err := gzip.NewReader(bytes.NewReader(r.BodyBytes))
		if err != nil {
			return fmt.Errorf("response: gzip: %w", err)
		}
		defer gz.Close()
		reader = gz
	} else {
		zr, err := zlib.NewReader(bytes.NewReader(r.BodyBytes))
		if err != nil {
			return fmt.Errorf("response: deflate: %w", err)
		}
		defer zr.Close()
		reader = zr
	}

	const maxDecompressed = 10 * 1024 * 1024
	buf := parametros.GetBuffer()
	defer parametros.PutBuffer(buf)
	if _, err := io.Copy(buf, io.LimitReader(reader, maxDecompressed+1)); err != nil {
		return fmt.Errorf("response: descomprimiendo: %w", err)
	}
	out := append([]byte(nil), buf.Bytes()...)
	// NO devolver r.poolBuf al pool aquÃ­: Result.Body puede seguir
	// aliasando el mismo array (ver newResponseFromHTTP/doOnce) y un
	// buffer reutilizado corromperÃ­a esa referencia. Se descarta y el
	// GC lo reclama â€” coste mÃ­nimo y sin aliasing.
	r.BodyBytes = out
	r.poolBuf = nil
	r.decompressed = true
	return nil
}

func (r *Response) GetCookie(name string) *http.Cookie {
	if r == nil || r.Headers == nil {
		return nil
	}
	for _, raw := range r.Headers.Values("Set-Cookie") {
		cookie, err := http.ParseSetCookie(raw)
		if err == nil && strings.EqualFold(cookie.Name, name) {
			return cookie
		}
	}
	return nil
}
func (r *Response) GetCookieValue(name string) string {
	if cookie := r.GetCookie(name); cookie != nil {
		return cookie.Value
	}
	return ""
}
func (r *Response) HasCookie(name string) bool { return r.GetCookie(name) != nil }
func (r *Response) GetAllCookies() []*http.Cookie {
	if r == nil || r.Headers == nil {
		return nil
	}
	var out []*http.Cookie
	for _, raw := range r.Headers.Values("Set-Cookie") {
		if cookie, err := http.ParseSetCookie(raw); err == nil {
			out = append(out, cookie)
		}
	}
	return out
}
func (r *Response) CookiesToString() string {
	cookies := r.GetAllCookies()
	if len(cookies) == 0 {
		return ""
	}
	parts := make([]string, 0, len(cookies))
	for _, cookie := range cookies {
		parts = append(parts, cookie.Name+"="+cookie.Value)
	}
	return strings.Join(parts, "; ")
}
func (r *Response) GetURLRedirect() string {
	if r == nil {
		return ""
	}
	if r.FinalURL != "" && r.StatusCode < 300 {
		return r.FinalURL
	}
	location := r.HeaderValue("Location")
	if location != "" && r.FinalURL != "" {
		if base, err := url.Parse(r.FinalURL); err == nil {
			if ref, err := url.Parse(location); err == nil {
				return base.ResolveReference(ref).String()
			}
		}
	}
	return location
}

// Result conserva la API existente y aÃ±ade la respuesta tipada.
type Result struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	BodyBytes  int
	BytesSent  int64 // tamaÃ±o estimado wire del request de ESTE intento
	// BytesReceived es el tamaÃ±o estimado wire de la respuesta de
	// ESTE intento (status-line + headers + body; cota superior si
	// el body venÃ­a comprimido).
	BytesReceived int64
	Elapsed       time.Duration
	Attempt       int
	Response      *Response
	// TotalBytesSent/TotalBytesReceived acumulan TODOS los intentos
	// del Session.Do que produjo este Result (incluye reintentos:
	// cada intento consume proxy y bandwidth). 0 en respuestas
	// construidas manualmente fuera de Do.
	TotalBytesSent     int64
	TotalBytesReceived int64
}

func (r *Result) OK() bool {
	return r != nil && r.StatusCode >= 200 && r.StatusCode < 300
}
func (r *Result) IsSuccess() bool {
	return r.OK()
}
func (r *Result) IsServerError() bool {
	return r != nil && r.StatusCode >= 500
}
func (r *Result) String() string {
	if r == nil {
		return ""
	}
	return string(r.Body)
}
func (r *Result) HeaderValue(name string) string {
	if r == nil || r.Header == nil {
		return ""
	}
	return r.Header.Get(name)
}
func (r *Result) GetURLRedirect() string {
	if r == nil || r.Response == nil {
		return ""
	}
	return r.Response.GetURLRedirect()
}
func (r *Result) Release() {
	if r == nil {
		return
	}
	if r.Response != nil {
		r.Response.Release()
	}
	r.Body = nil
}
func (r *Result) PreserveBodyForError() {
	if r == nil {
		return
	}
	if len(r.Body) > 0 {
		safe := make([]byte, len(r.Body))
		copy(safe, r.Body)
		r.Body = safe
	}
	if r.Response != nil {
		r.Response.PreserveBodyForError()
	}
	r.BodyBytes = len(r.Body)
}
func (r *Result) ContainsText(text string) bool {
	return r != nil && text != "" && bytes.Contains(r.Body, []byte(text))
}
func (r *Result) ContainsAnyText(texts ...string) bool {
	for _, text := range texts {
		if r.ContainsText(text) {
			return true
		}
	}
	return false
}
func (r *Result) JSONUnmarshal(dest any) error {
	if r == nil || len(r.Body) == 0 {
		return parametros.ErrEmptyResponseBody
	}
	return json.Unmarshal(r.Body, dest)
}
func (r *Result) RetryAfter() time.Duration {
	if r == nil || r.Header == nil {
		return 0
	}
	value := strings.TrimSpace(r.Header.Get("Retry-After"))
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if parsed, err := http.ParseTime(value); err == nil {
		if wait := time.Until(parsed); wait > 0 {
			return wait
		}
	}
	return 0
}

// readResponseBody lee el body en un buffer pooled y drena selectivamente
// el excedente para conservar keep-alive cuando es razonable.
func readResponseBody(resp *http.Response, maxBody int64) (*bytes.Buffer, []byte, bool, error) {
	if maxBody <= 0 {
		maxBody = 4 * 1024 * 1024
	}
	buf := parametros.GetBuffer()
	limit := maxBody + 1
	n, err := buf.ReadFrom(io.LimitReader(resp.Body, limit))
	if err != nil {
		parametros.PutBuffer(buf)
		return nil, nil, false, err
	}
	if int64(n) <= maxBody {
		body := buf.Bytes()
		return buf, body, false, nil
	}
	body := append([]byte(nil), buf.Bytes()[:maxBody]...)
	drainResponseBody(resp, resp.ContentLength-maxBody)
	return buf, body, true, nil
}

func drainResponseBody(resp *http.Response, remaining int64) {
	if resp == nil || resp.Body == nil || remaining <= 0 || remaining > 256*1024 {
		return
	}
	if resp.ProtoMajor >= 2 {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, remaining))
}

func containsBytesFold(body []byte, needle string) bool {
	if needle == "" {
		return true
	}
	if len(body) < len(needle) {
		return false
	}
	for i := 0; i+len(needle) <= len(body); i++ {
		match := true
		for j := 0; j < len(needle); j++ {
			got := body[i+j]
			want := needle[j]
			if 'A' <= got && got <= 'Z' {
				got += 'a' - 'A'
			}
			if 'A' <= want && want <= 'Z' {
				want += 'a' - 'A'
			}
			if got != want {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
