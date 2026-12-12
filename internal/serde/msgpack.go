package serde

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
)

// msgpackToJSON decodes MessagePack to JSON, keeping map key order. Counts
// are checked against the bytes left and nesting is bounded, so a small
// payload cannot claim huge maps or recurse without end.
func msgpackToJSON(data []byte) ([]byte, error) {
	reader := &msgpackReader{data: data}
	out, err := reader.value(nil, 0)
	if err != nil {
		return nil, fmt.Errorf("msgpack: %w", err)
	}
	if reader.pos != len(data) {
		return nil, fmt.Errorf("msgpack: %d bytes left after the value", len(data)-reader.pos)
	}
	return out, nil
}

const (
	maxMsgpackDepth  = 64
	maxMsgpackOutput = 16 << 20
)

type msgpackReader struct {
	data []byte
	pos  int
}

func (r *msgpackReader) take(size uint64) ([]byte, error) {
	if size > uint64(len(r.data)-r.pos) {
		return nil, errShort
	}
	chunk := r.data[r.pos : r.pos+int(size)]
	r.pos += int(size)
	return chunk, nil
}

func (r *msgpackReader) uint(size int) (uint64, error) {
	chunk, err := r.take(uint64(size))
	if err != nil {
		return 0, err
	}
	switch size {
	case 1:
		return uint64(chunk[0]), nil
	case 2:
		return uint64(binary.BigEndian.Uint16(chunk)), nil
	case 4:
		return uint64(binary.BigEndian.Uint32(chunk)), nil
	}
	return binary.BigEndian.Uint64(chunk), nil
}

var errShort = errors.New("data ends early")

func appendString(out []byte, text string) []byte {
	encoded, _ := json.Marshal(text)
	return append(out, encoded...)
}

func appendFloat(out []byte, value float64, bits int) []byte {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return appendString(out, strconv.FormatFloat(value, 'g', -1, bits))
	}
	return strconv.AppendFloat(out, value, 'g', -1, bits)
}

func (r *msgpackReader) value(out []byte, depth int) ([]byte, error) {
	if depth > maxMsgpackDepth {
		return nil, errors.New("nested too deep")
	}
	if len(out) > maxMsgpackOutput {
		return nil, errors.New("decoded data is too large")
	}
	head, err := r.uint(1)
	if err != nil {
		return nil, err
	}
	code := byte(head)
	switch {
	case code <= 0x7f:
		return strconv.AppendUint(out, uint64(code), 10), nil
	case code >= 0xe0:
		return strconv.AppendInt(out, int64(int8(code)), 10), nil
	case code >= 0x80 && code <= 0x8f:
		return r.object(out, uint64(code&0x0f), depth)
	case code >= 0x90 && code <= 0x9f:
		return r.array(out, uint64(code&0x0f), depth)
	case code >= 0xa0 && code <= 0xbf:
		return r.text(out, uint64(code&0x1f))
	}
	switch code {
	case 0xc0:
		return append(out, "null"...), nil
	case 0xc2:
		return append(out, "false"...), nil
	case 0xc3:
		return append(out, "true"...), nil
	case 0xcc, 0xcd, 0xce, 0xcf:
		value, err := r.uint(1 << (code - 0xcc))
		return strconv.AppendUint(out, value, 10), err
	case 0xd0, 0xd1, 0xd2, 0xd3:
		size := 1 << (code - 0xd0)
		value, err := r.uint(size)
		shift := 64 - 8*size
		return strconv.AppendInt(out, int64(value<<shift)>>shift, 10), err
	case 0xca:
		value, err := r.uint(4)
		return appendFloat(out, float64(math.Float32frombits(uint32(value))), 32), err
	case 0xcb:
		value, err := r.uint(8)
		return appendFloat(out, math.Float64frombits(value), 64), err
	case 0xd9, 0xda, 0xdb:
		size, err := r.uint(1 << (code - 0xd9))
		if err != nil {
			return nil, err
		}
		return r.text(out, size)
	case 0xc4, 0xc5, 0xc6:
		size, err := r.uint(1 << (code - 0xc4))
		if err != nil {
			return nil, err
		}
		chunk, err := r.take(size)
		if err != nil {
			return nil, err
		}
		if utf8.Valid(chunk) {
			return appendString(out, string(chunk)), nil
		}
		return appendString(out, base64.StdEncoding.EncodeToString(chunk)), nil
	case 0xdc, 0xdd:
		count, err := r.uint(2 << (code - 0xdc))
		if err != nil {
			return nil, err
		}
		return r.array(out, count, depth)
	case 0xde, 0xdf:
		count, err := r.uint(2 << (code - 0xde))
		if err != nil {
			return nil, err
		}
		return r.object(out, count, depth)
	case 0xd4, 0xd5, 0xd6, 0xd7, 0xd8:
		return r.extension(out, 1<<(code-0xd4))
	case 0xc7, 0xc8, 0xc9:
		size, err := r.uint(1 << (code - 0xc7))
		if err != nil {
			return nil, err
		}
		return r.extension(out, size)
	}
	return nil, fmt.Errorf("unknown type byte 0x%02x", code)
}

func (r *msgpackReader) peek() byte {
	if r.pos >= len(r.data) {
		return 0xc1 // never used: the next read reports the short data
	}
	return r.data[r.pos]
}

func (r *msgpackReader) text(out []byte, size uint64) ([]byte, error) {
	chunk, err := r.take(size)
	if err != nil {
		return nil, err
	}
	return appendString(out, string(chunk)), nil
}

func (r *msgpackReader) array(out []byte, count uint64, depth int) ([]byte, error) {
	// Every item takes at least one byte.
	if count > uint64(len(r.data)-r.pos) {
		return nil, errShort
	}
	out = append(out, '[')
	for index := range count {
		if index > 0 {
			out = append(out, ',')
		}
		var err error
		if out, err = r.value(out, depth+1); err != nil {
			return nil, err
		}
	}
	return append(out, ']'), nil
}

func (r *msgpackReader) object(out []byte, count uint64, depth int) ([]byte, error) {
	// Every entry takes at least two bytes.
	if count > uint64(len(r.data)-r.pos)/2 {
		return nil, errShort
	}
	out = append(out, '{')
	for index := range count {
		if index > 0 {
			out = append(out, ',')
		}
		// JSON keys are strings: numbers, booleans and null keys are written
		// as their text. Container keys would nest quoting without end.
		if code := r.peek(); (code >= 0x80 && code <= 0x9f) || (code >= 0xdc && code <= 0xdf) ||
			(code >= 0xd4 && code <= 0xd8) || (code >= 0xc7 && code <= 0xc9) {
			return nil, errors.New("map keys must be strings, numbers, booleans or null")
		}
		key, err := r.value(nil, depth+1)
		if err != nil {
			return nil, err
		}
		if len(key) > 0 && key[0] == '"' {
			out = append(out, key...)
		} else {
			out = appendString(out, string(key))
		}
		out = append(out, ':')
		if out, err = r.value(out, depth+1); err != nil {
			return nil, err
		}
	}
	return append(out, '}'), nil
}

// extension shows the timestamp extension (-1) as RFC 3339 and others as
// {"ext": type, "data": base64}.
func (r *msgpackReader) extension(out []byte, size uint64) ([]byte, error) {
	kind, err := r.uint(1)
	if err != nil {
		return nil, err
	}
	chunk, err := r.take(size)
	if err != nil {
		return nil, err
	}
	if int8(kind) == -1 {
		var at time.Time
		switch len(chunk) {
		case 4:
			at = time.Unix(int64(binary.BigEndian.Uint32(chunk)), 0)
		case 8:
			both := binary.BigEndian.Uint64(chunk)
			at = time.Unix(int64(both&0x3ffffffff), int64(both>>34))
		case 12:
			at = time.Unix(int64(binary.BigEndian.Uint64(chunk[4:])), int64(binary.BigEndian.Uint32(chunk)))
		}
		if !at.IsZero() || len(chunk) == 4 || len(chunk) == 8 || len(chunk) == 12 {
			return appendString(out, at.UTC().Format(time.RFC3339Nano)), nil
		}
	}
	out = append(out, `{"ext":`...)
	out = strconv.AppendInt(out, int64(int8(kind)), 10)
	out = append(out, `,"data":`...)
	out = appendString(out, base64.StdEncoding.EncodeToString(chunk))
	return append(out, '}'), nil
}
