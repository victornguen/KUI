package kafka

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
)

// MaskingConfig hides sensitive data before it leaves the server. It applies
// to everything read: the message list, search, live tail and export.
type MaskingConfig struct {
	// Headers are regular expressions for header names, matched against the
	// whole name, ignoring case. A JWT keeps its header and claims and loses
	// the signature; any other value is hidden. Default: token, authorization.
	Headers []string `yaml:"headers"`
	// Fields are regular expressions for JSON field names at any depth of
	// keys and values, matched against the whole name, ignoring case.
	Fields []string `yaml:"fields"`
}

// Masker applies a MaskingConfig.
type Masker struct {
	headers []*regexp.Regexp
	fields  []*regexp.Regexp
}

// MaskedValue replaces a masked JSON field.
const MaskedValue = "***"

// HidesHeader reports whether a header's value is masked when read.
func (m *Masker) HidesHeader(name string) bool { return m != nil && matchesAny(m.headers, name) }

// HasFields reports whether JSON field rules are configured.
func (m *Masker) HasFields() bool { return m != nil && len(m.fields) > 0 }

// NewMasker compiles the patterns.
func NewMasker(config MaskingConfig) (*Masker, error) {
	if config.Headers == nil {
		config.Headers = []string{"token", "authorization"}
	}
	compile := func(kind string, patterns []string) ([]*regexp.Regexp, error) {
		result := make([]*regexp.Regexp, 0, len(patterns))
		for _, pattern := range patterns {
			compiled, err := regexp.Compile("(?i)^(?:" + pattern + ")$")
			if err != nil {
				return nil, fmt.Errorf("masking.%s: %w", kind, err)
			}
			result = append(result, compiled)
		}
		return result, nil
	}
	headers, err := compile("headers", config.Headers)
	if err != nil {
		return nil, err
	}
	fields, err := compile("fields", config.Fields)
	if err != nil {
		return nil, err
	}
	return &Masker{headers: headers, fields: fields}, nil
}

func matchesAny(patterns []*regexp.Regexp, name string) bool {
	return slices.ContainsFunc(patterns, func(pattern *regexp.Regexp) bool { return pattern.MatchString(name) })
}

// Apply returns the record with masked headers, key and value.
func (m *Masker) Apply(record Record) Record {
	if m == nil {
		return record
	}
	if len(m.headers) > 0 {
		record.Headers = slices.Clone(record.Headers)
		for index, header := range record.Headers {
			if matchesAny(m.headers, header.Key) {
				record.Headers[index].Value = []byte(redactToken(string(header.Value)))
				record.Headers[index].Masked = true
			}
		}
	}
	if len(m.fields) > 0 {
		key, value := m.maskJSON(record.Key), m.maskJSON(record.Value)
		record.Masked = record.Masked || !bytes.Equal(key, record.Key) || !bytes.Equal(value, record.Value)
		record.Key, record.Value = key, value
	}
	return record
}

// MaskRow masks a ksqlDB result row, a JSON array: columns named like a
// masked field are hidden whole, structs and maps inside are masked like JSON.
func (m *Masker) MaskRow(columns []string, row []byte) ([]byte, bool) {
	if !m.HasFields() {
		return row, false
	}
	var values []json.RawMessage
	if json.Unmarshal(row, &values) != nil {
		return row, false
	}
	changed := false
	for index, value := range values {
		masked := value
		if index < len(columns) && matchesAny(m.fields, columns[index]) && string(value) != "null" {
			masked = json.RawMessage(`"` + MaskedValue + `"`)
		} else {
			masked = m.maskJSON(value)
		}
		changed = changed || !bytes.Equal(masked, value)
		values[index] = masked
	}
	if !changed {
		return row, false
	}
	out, err := json.Marshal(values)
	if err != nil {
		return row, false
	}
	return out, true
}

// maskJSON replaces the values of matching fields with "***", keeping the
// order of keys. Anything that is not JSON is returned as is; so is JSON
// without matching fields, with its original formatting.
func (m *Masker) maskJSON(data []byte) []byte {
	// The UI shows JSON after whitespace or a BOM too, so mask it there as well.
	trimmed := bytes.TrimLeft(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")), " \t\r\n")
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') || !json.Valid(trimmed) {
		return data
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var out bytes.Buffer
	changed := false
	var value func(out *bytes.Buffer, masked bool)
	value = func(out *bytes.Buffer, masked bool) {
		token, _ := decoder.Token()
		if masked {
			changed = true
			out.WriteString(`"` + MaskedValue + `"`)
			out = &bytes.Buffer{} // the masked value is read but not written
		}
		delim, isDelim := token.(json.Delim)
		if !isDelim {
			// The UI also expands JSON nested in a string, so mask inside it.
			if text, ok := token.(string); ok {
				if masked := m.maskJSON([]byte(text)); string(masked) != text {
					changed = true
					token = string(masked)
				}
			}
			writeToken(out, token)
			return
		}
		out.WriteByte(byte(delim))
		for first := true; decoder.More(); first = false {
			if !first {
				out.WriteByte(',')
			}
			if delim == '{' {
				key, _ := decoder.Token()
				name, _ := key.(string)
				writeToken(out, name)
				out.WriteByte(':')
				value(out, matchesAny(m.fields, name))
			} else {
				value(out, false)
			}
		}
		closing, _ := decoder.Token()
		out.WriteByte(byte(closing.(json.Delim)))
	}
	value(&out, false)
	if !changed {
		return data
	}
	return out.Bytes()
}

// writeToken writes a JSON scalar without escaping <, > and &.
func writeToken(out *bytes.Buffer, token any) {
	encoder := json.NewEncoder(out)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(token)
	out.Truncate(out.Len() - 1) // Encode adds a newline
}
