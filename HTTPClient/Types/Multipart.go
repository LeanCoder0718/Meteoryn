package types

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"sort"
	"strings"
)

const (
	webkitBoundaryPrefix = "----WebKitFormBoundary"
	boundaryCharset      = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

// MultipartField modela un campo individual (texto o archivo) en multipart/form-data.
type MultipartField struct {
	Name        string
	Value       string
	Filename    string
	ContentType string
	Data        []byte
}

// MF es un helper rápido para declarar campos de texto multipart.
func MF(name, value string) MultipartField {
	return MultipartField{Name: name, Value: value}
}

// MFile es un helper rápido para declarar un archivo adjunto en multipart.
func MFile(name, filename, contentType string, data []byte) MultipartField {
	return MultipartField{
		Name:        name,
		Filename:    filename,
		ContentType: contentType,
		Data:        data,
	}
}

// GenerateWebKitBoundary genera un delimitador criptoseguro idéntico al de Chrome/WebKit.
func GenerateWebKitBoundary() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("multipart: error leyendo crypto/rand: %w", err)
	}
	var sb strings.Builder
	sb.Grow(len(webkitBoundaryPrefix) + 16)
	sb.WriteString(webkitBoundaryPrefix)
	for i := 0; i < 16; i++ {
		sb.WriteByte(boundaryCharset[int(raw[i])%len(boundaryCharset)])
	}
	return sb.String(), nil
}

// MultipartBuilder construye payloads multipart/form-data con delimitadores WebKit reales.
type MultipartBuilder struct {
	fields   []MultipartField
	boundary string
}

// NewMultipart crea una nueva instancia de MultipartBuilder.
func NewMultipart() *MultipartBuilder {
	return &MultipartBuilder{
		fields: make([]MultipartField, 0, 8),
	}
}

func (m *MultipartBuilder) AddField(name, value string) *MultipartBuilder {
	if m == nil {
		m = NewMultipart()
	}
	m.fields = append(m.fields, MultipartField{Name: name, Value: value})
	return m
}

func (m *MultipartBuilder) AddFile(name, filename, contentType string, data []byte) *MultipartBuilder {
	if m == nil {
		m = NewMultipart()
	}
	m.fields = append(m.fields, MultipartField{
		Name:        name,
		Filename:    filename,
		ContentType: contentType,
		Data:        data,
	})
	return m
}

func (m *MultipartBuilder) SetBoundary(boundary string) *MultipartBuilder {
	if m == nil {
		m = NewMultipart()
	}
	m.boundary = sanitizeHeaderValue(boundary)
	return m
}

func (m *MultipartBuilder) Fields() []MultipartField {
	if m == nil {
		return nil
	}
	return m.fields
}

func sanitizeHeaderValue(v string) string {
	return strings.NewReplacer("\r", "", "\n", "").Replace(v)
}

func (m *MultipartBuilder) estimateSize(boundary string) int {
	if m == nil {
		return 0
	}
	bLen := len(boundary)
	total := 0
	for _, f := range m.fields {
		total += 2 + bLen + 2     // "--" + boundary + "\r\n"
		total += 38 + len(f.Name) // Content-Disposition: form-data; name="..."
		if f.Filename != "" {
			total += 13 + len(f.Filename) // ; filename="..."
		}
		total += 2 // "\r\n"
		if f.ContentType != "" {
			total += 16 + len(f.ContentType) + 2
		} else if f.Filename != "" {
			total += 40 // Content-Type: application/octet-stream\r\n
		}
		total += 2
		if len(f.Data) > 0 {
			total += len(f.Data) + 2
		} else {
			total += len(f.Value) + 2
		}
	}
	total += 2 + bLen + 4 // "--" + boundary + "--\r\n"
	return total
}

func (m *MultipartBuilder) Build() (body []byte, contentType string, err error) {
	if m == nil {
		return nil, "", fmt.Errorf("multipart: MultipartBuilder es nil")
	}
	boundary := sanitizeHeaderValue(m.boundary)
	if boundary == "" {
		boundary, err = GenerateWebKitBoundary()
		if err != nil {
			return nil, "", err
		}
	}

	buf := bytes.NewBuffer(make([]byte, 0, m.estimateSize(boundary)))

	for _, f := range m.fields {
		buf.WriteString("--")
		buf.WriteString(boundary)
		buf.WriteString("\r\n")

		ct := sanitizeHeaderValue(f.ContentType)
		if f.Filename != "" {
			fmt.Fprintf(buf, "Content-Disposition: form-data; name=%q; filename=%q\r\n", f.Name, f.Filename)
			if ct != "" {
				fmt.Fprintf(buf, "Content-Type: %s\r\n", ct)
			} else {
				buf.WriteString("Content-Type: application/octet-stream\r\n")
			}
		} else {
			fmt.Fprintf(buf, "Content-Disposition: form-data; name=%q\r\n", f.Name)
			if ct != "" {
				fmt.Fprintf(buf, "Content-Type: %s\r\n", ct)
			}
		}

		buf.WriteString("\r\n")

		if len(f.Data) > 0 {
			buf.Write(f.Data)
		} else {
			buf.WriteString(f.Value)
		}
		buf.WriteString("\r\n")
	}

	buf.WriteString("--")
	buf.WriteString(boundary)
	buf.WriteString("--\r\n")

	contentType = "multipart/form-data; boundary=" + boundary
	return buf.Bytes(), contentType, nil
}

// BuildMultipart construye el cuerpo multipart directamente a partir de campos variádicos.
func BuildMultipart(fields ...MultipartField) (body []byte, contentType string, err error) {
	mb := NewMultipart()
	mb.fields = fields
	return mb.Build()
}

// BuildMultipartFromMap construye un cuerpo multipart a partir de un mapa clave-valor ordenado.
func BuildMultipartFromMap(m map[string]string) (body []byte, contentType string, err error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	mb := NewMultipart()
	for _, k := range keys {
		mb.AddField(k, m[k])
	}
	return mb.Build()
}
