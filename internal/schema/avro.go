package schema

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/hamba/avro/v2"
)

// Avro binary <-> JSON, walking the schema. Records keep the schema's field
// order, unions show the plain value, and logical types read as people write
// them: timestamps as RFC 3339, dates as YYYY-MM-DD, decimals as strings.
// bytes and non-decimal fixed are base64. The writer accepts the same JSON
// (and numbers for timestamps and decimals), so a decoded message can be
// edited and encoded again.

const (
	maxAvroDepth = 64
	maxAvroItems = 1 << 20
	// maxAvroOutput bounds decoded JSON: records of null fields take no
	// bytes, so a small payload could otherwise expand without limit.
	maxAvroOutput = 16 << 20
	// maxAvroSteps bounds the encoder's work: trying union branches of
	// nested unions would otherwise grow exponentially.
	maxAvroSteps = 200_000
)

type avroReader struct {
	data  []byte
	pos   int
	items int
	out   bytes.Buffer
}

func avroToJSON(schema avro.Schema, data []byte) ([]byte, error) {
	reader := &avroReader{data: data}
	if err := reader.value(schema, 0); err != nil {
		return nil, fmt.Errorf("avro: %w", err)
	}
	if reader.pos != len(data) {
		return nil, fmt.Errorf("avro: %d bytes left after the value", len(data)-reader.pos)
	}
	return reader.out.Bytes(), nil
}

var errShort = errors.New("data is shorter than the schema")

func (r *avroReader) long() (int64, error) {
	value, size := binary.Varint(r.data[r.pos:])
	if size <= 0 {
		return 0, errShort
	}
	r.pos += size
	return value, nil
}

func (r *avroReader) take(size int64) ([]byte, error) {
	if size < 0 || size > int64(len(r.data)-r.pos) {
		return nil, errShort
	}
	chunk := r.data[r.pos : r.pos+int(size)]
	r.pos += int(size)
	return chunk, nil
}

func (r *avroReader) string(text string) {
	encoded, _ := json.Marshal(text)
	r.out.Write(encoded)
}

func (r *avroReader) float(value float64, bits int) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		r.string(strconv.FormatFloat(value, 'g', -1, bits))
		return
	}
	r.out.WriteString(strconv.FormatFloat(value, 'g', -1, bits))
}

func (r *avroReader) value(schema avro.Schema, depth int) error {
	if depth > maxAvroDepth {
		return errors.New("nested too deep")
	}
	if r.out.Len() > maxAvroOutput {
		return errors.New("decoded data is too large")
	}
	if ref, ok := schema.(*avro.RefSchema); ok {
		schema = ref.Schema()
	}
	switch schema.Type() {
	case avro.Null:
		r.out.WriteString("null")
	case avro.Boolean:
		chunk, err := r.take(1)
		if err != nil {
			return err
		}
		r.out.WriteString(strconv.FormatBool(chunk[0] != 0))
	case avro.Int, avro.Long:
		number, err := r.long()
		if err != nil {
			return err
		}
		r.logicalNumber(logicalOf(schema), number)
	case avro.Float:
		chunk, err := r.take(4)
		if err != nil {
			return err
		}
		r.float(float64(math.Float32frombits(binary.LittleEndian.Uint32(chunk))), 32)
	case avro.Double:
		chunk, err := r.take(8)
		if err != nil {
			return err
		}
		r.float(math.Float64frombits(binary.LittleEndian.Uint64(chunk)), 64)
	case avro.String, avro.Bytes:
		size, err := r.long()
		if err != nil {
			return err
		}
		chunk, err := r.take(size)
		if err != nil {
			return err
		}
		r.bytes(schema, chunk)
	case avro.Fixed:
		chunk, err := r.take(int64(schema.(*avro.FixedSchema).Size()))
		if err != nil {
			return err
		}
		r.bytes(schema, chunk)
	case avro.Enum:
		index, err := r.long()
		if err != nil {
			return err
		}
		symbols := schema.(*avro.EnumSchema).Symbols()
		if index < 0 || index >= int64(len(symbols)) {
			return fmt.Errorf("enum index %d out of range", index)
		}
		r.string(symbols[index])
	case avro.Union:
		index, err := r.long()
		if err != nil {
			return err
		}
		types := schema.(*avro.UnionSchema).Types()
		if index < 0 || index >= int64(len(types)) {
			return fmt.Errorf("union index %d out of range", index)
		}
		return r.value(types[index], depth+1)
	case avro.Record:
		r.out.WriteByte('{')
		for index, field := range schema.(*avro.RecordSchema).Fields() {
			if index > 0 {
				r.out.WriteByte(',')
			}
			r.string(field.Name())
			r.out.WriteByte(':')
			if err := r.value(field.Type(), depth+1); err != nil {
				return fmt.Errorf("%s: %w", field.Name(), err)
			}
		}
		r.out.WriteByte('}')
	case avro.Array:
		r.out.WriteByte('[')
		first := true
		if err := r.blocks(func() error {
			if !first {
				r.out.WriteByte(',')
			}
			first = false
			return r.value(schema.(*avro.ArraySchema).Items(), depth+1)
		}); err != nil {
			return err
		}
		r.out.WriteByte(']')
	case avro.Map:
		r.out.WriteByte('{')
		first := true
		if err := r.blocks(func() error {
			if !first {
				r.out.WriteByte(',')
			}
			first = false
			size, err := r.long()
			if err != nil {
				return err
			}
			key, err := r.take(size)
			if err != nil {
				return err
			}
			r.string(string(key))
			r.out.WriteByte(':')
			return r.value(schema.(*avro.MapSchema).Values(), depth+1)
		}); err != nil {
			return err
		}
		r.out.WriteByte('}')
	default:
		return fmt.Errorf("unsupported type %s", schema.Type())
	}
	return nil
}

// blocks reads array or map blocks: a count, then items, until a zero count.
// A negative count is followed by the block size in bytes.
func (r *avroReader) blocks(item func() error) error {
	for {
		count, err := r.long()
		if err != nil {
			return err
		}
		if count == 0 {
			return nil
		}
		if count < 0 {
			count = -count
			if _, err := r.long(); err != nil {
				return err
			}
		}
		for ; count > 0; count-- {
			// Items of type null take no bytes: count them, not the data.
			if r.items++; r.items > maxAvroItems {
				return errors.New("too many items")
			}
			if err := item(); err != nil {
				return err
			}
		}
	}
}

func logicalOf(schema avro.Schema) avro.LogicalSchema {
	if logical, ok := schema.(avro.LogicalTypeSchema); ok {
		return logical.Logical()
	}
	return nil
}

func (r *avroReader) logicalNumber(logical avro.LogicalSchema, number int64) {
	if logical != nil {
		switch logical.Type() {
		case avro.Date:
			r.string(time.Unix(number*86400, 0).UTC().Format(time.DateOnly))
			return
		case avro.TimestampMillis:
			r.string(time.UnixMilli(number).UTC().Format(time.RFC3339Nano))
			return
		case avro.TimestampMicros:
			r.string(time.UnixMicro(number).UTC().Format(time.RFC3339Nano))
			return
		case avro.LocalTimestampMillis:
			r.string(time.UnixMilli(number).UTC().Format(localLayout))
			return
		case avro.LocalTimestampMicros:
			r.string(time.UnixMicro(number).UTC().Format(localLayout))
			return
		}
	}
	r.out.WriteString(strconv.FormatInt(number, 10))
}

const localLayout = "2006-01-02T15:04:05.999999999"

func (r *avroReader) bytes(schema avro.Schema, chunk []byte) {
	if schema.Type() == avro.String {
		r.string(string(chunk))
		return
	}
	if decimal, ok := logicalOf(schema).(*avro.DecimalLogicalSchema); ok {
		r.string(decimalString(chunk, decimal.Scale()))
		return
	}
	r.string(base64.StdEncoding.EncodeToString(chunk))
}

// decimalString reads a big-endian two's complement unscaled integer.
func decimalString(chunk []byte, scale int) string {
	unscaled := new(big.Int).SetBytes(chunk)
	if len(chunk) > 0 && chunk[0]&0x80 != 0 {
		unscaled.Sub(unscaled, new(big.Int).Lsh(big.NewInt(1), uint(len(chunk)*8)))
	}
	text := unscaled.String()
	if scale <= 0 {
		return text
	}
	negative := strings.HasPrefix(text, "-")
	text = strings.TrimPrefix(text, "-")
	if len(text) <= scale {
		text = strings.Repeat("0", scale-len(text)+1) + text
	}
	text = text[:len(text)-scale] + "." + text[len(text)-scale:]
	if negative {
		text = "-" + text
	}
	return text
}

// jsonToAvro encodes JSON (numbers kept as json.Number) with the schema.
func jsonToAvro(schema avro.Schema, data []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("not valid JSON: %w", err)
	}
	if decoder.More() {
		return nil, errors.New("not valid JSON: more than one value")
	}
	return (&avroWriter{}).write(nil, schema, value, 0)
}

type avroWriter struct{ steps int }

var errTooComplex = errors.New(`too complex to encode: name union branches as {"<type>": value}`)

// pathError prefixes errors with the JSON path of the value.
func pathError(path string, err error) error {
	var nested *avroPathError
	if errors.As(err, &nested) {
		return &avroPathError{path: path + "." + nested.path, err: nested.err}
	}
	return &avroPathError{path: path, err: err}
}

type avroPathError struct {
	path string
	err  error
}

func (e *avroPathError) Error() string { return e.path + ": " + e.err.Error() }

func (w *avroWriter) write(out []byte, schema avro.Schema, value any, depth int) ([]byte, error) {
	if depth > maxAvroDepth {
		return nil, errors.New("nested too deep")
	}
	if w.steps++; w.steps > maxAvroSteps {
		return nil, errTooComplex
	}
	if ref, ok := schema.(*avro.RefSchema); ok {
		schema = ref.Schema()
	}
	mismatch := func() error { return fmt.Errorf("expected %s, got %s", schema.Type(), jsonKind(value)) }
	switch schema.Type() {
	case avro.Null:
		if value != nil {
			return nil, mismatch()
		}
		return out, nil
	case avro.Boolean:
		flag, ok := value.(bool)
		if !ok {
			return nil, mismatch()
		}
		if flag {
			return append(out, 1), nil
		}
		return append(out, 0), nil
	case avro.Int, avro.Long:
		number, err := logicalToNumber(logicalOf(schema), value)
		if err != nil {
			return nil, err
		}
		if schema.Type() == avro.Int && (number < math.MinInt32 || number > math.MaxInt32) {
			return nil, fmt.Errorf("%d does not fit an int", number)
		}
		return binary.AppendVarint(out, number), nil
	case avro.Float, avro.Double:
		number, err := floatOf(value)
		if err != nil {
			return nil, mismatch()
		}
		if schema.Type() == avro.Float {
			return binary.LittleEndian.AppendUint32(out, math.Float32bits(float32(number))), nil
		}
		return binary.LittleEndian.AppendUint64(out, math.Float64bits(number)), nil
	case avro.String:
		text, ok := value.(string)
		if !ok {
			return nil, mismatch()
		}
		return append(binary.AppendVarint(out, int64(len(text))), text...), nil
	case avro.Bytes, avro.Fixed:
		chunk, err := bytesOf(schema, value)
		if err != nil {
			return nil, err
		}
		if fixed, ok := schema.(*avro.FixedSchema); ok {
			if len(chunk) != fixed.Size() {
				return nil, fmt.Errorf("expected %d bytes, got %d", fixed.Size(), len(chunk))
			}
			return append(out, chunk...), nil
		}
		return append(binary.AppendVarint(out, int64(len(chunk))), chunk...), nil
	case avro.Enum:
		text, ok := value.(string)
		if !ok {
			return nil, mismatch()
		}
		for index, symbol := range schema.(*avro.EnumSchema).Symbols() {
			if symbol == text {
				return binary.AppendVarint(out, int64(index)), nil
			}
		}
		return nil, fmt.Errorf("%q is not one of %v", text, schema.(*avro.EnumSchema).Symbols())
	case avro.Union:
		return w.union(out, schema.(*avro.UnionSchema), value, depth)
	case avro.Record:
		object, ok := value.(map[string]any)
		if !ok {
			return nil, mismatch()
		}
		fields := schema.(*avro.RecordSchema).Fields()
		known := make(map[string]bool, len(fields))
		for _, field := range fields {
			known[field.Name()] = true
			item, present := object[field.Name()]
			if !present {
				if !field.HasDefault() {
					return nil, pathError(field.Name(), errors.New("required"))
				}
				item = defaultJSON(field.Default())
			}
			var err error
			if out, err = w.write(out, field.Type(), item, depth+1); err != nil {
				return nil, pathError(field.Name(), err)
			}
		}
		for name := range object {
			if !known[name] {
				return nil, pathError(name, errors.New("not in the schema"))
			}
		}
		return out, nil
	case avro.Array:
		items, ok := value.([]any)
		if !ok {
			return nil, mismatch()
		}
		if len(items) > 0 {
			out = binary.AppendVarint(out, int64(len(items)))
			for index, item := range items {
				var err error
				if out, err = w.write(out, schema.(*avro.ArraySchema).Items(), item, depth+1); err != nil {
					return nil, pathError(strconv.Itoa(index), err)
				}
			}
		}
		return append(out, 0), nil
	case avro.Map:
		object, ok := value.(map[string]any)
		if !ok {
			return nil, mismatch()
		}
		if len(object) > 0 {
			out = binary.AppendVarint(out, int64(len(object)))
			for key, item := range object {
				out = append(binary.AppendVarint(out, int64(len(key))), key...)
				var err error
				if out, err = w.write(out, schema.(*avro.MapSchema).Values(), item, depth+1); err != nil {
					return nil, pathError(key, err)
				}
			}
		}
		return append(out, 0), nil
	}
	return nil, fmt.Errorf("unsupported type %s", schema.Type())
}

// writeUnion takes the plain value, or the Avro JSON form {"<branch>": value}
// when the object's only key names a branch.
func (w *avroWriter) union(out []byte, union *avro.UnionSchema, value any, depth int) ([]byte, error) {
	types := union.Types()
	if object, ok := value.(map[string]any); ok && len(object) == 1 {
		for key, inner := range object {
			for index, branch := range types {
				if branchName(branch) == key || shortName(branch) == key {
					if encoded, err := w.write(binary.AppendVarint(out, int64(index)), branch, inner, depth+1); err == nil {
						return encoded, nil
					}
				}
			}
		}
	}
	var firstErr error
	for index, branch := range types {
		encoded, err := w.write(binary.AppendVarint(out, int64(index)), branch, value, depth+1)
		if err == nil {
			return encoded, nil
		}
		if errors.Is(err, errTooComplex) {
			return nil, err
		}
		if firstErr == nil && (value == nil) == (branch.Type() == avro.Null) {
			firstErr = err
		}
	}
	names := make([]string, len(types))
	for index, branch := range types {
		names[index] = branchName(branch)
	}
	if firstErr != nil && len(types) <= 2 {
		return nil, firstErr
	}
	return nil, fmt.Errorf("%s fits none of %v", jsonKind(value), names)
}

func branchName(schema avro.Schema) string {
	if ref, ok := schema.(*avro.RefSchema); ok {
		schema = ref.Schema()
	}
	if named, ok := schema.(avro.NamedSchema); ok {
		return named.FullName()
	}
	return string(schema.Type())
}

func shortName(schema avro.Schema) string {
	if ref, ok := schema.(*avro.RefSchema); ok {
		schema = ref.Schema()
	}
	if named, ok := schema.(avro.NamedSchema); ok {
		return named.Name()
	}
	return string(schema.Type())
}

func jsonKind(value any) string {
	switch value.(type) {
	case nil:
		return "null"
	case bool:
		return "a boolean"
	case json.Number, float64:
		return "a number"
	case string:
		return "a string"
	case []any:
		return "an array"
	case map[string]any:
		return "an object"
	}
	return fmt.Sprintf("%T", value)
}

func floatOf(value any) (float64, error) {
	switch typed := value.(type) {
	case json.Number:
		return typed.Float64()
	case float64:
		return typed, nil
	case string: // NaN and infinities, the way the reader writes them
		number, err := strconv.ParseFloat(typed, 64)
		if err == nil && (math.IsNaN(number) || math.IsInf(number, 0)) {
			return number, nil
		}
	}
	return 0, errors.New("not a number")
}

func logicalToNumber(logical avro.LogicalSchema, value any) (int64, error) {
	if text, ok := value.(string); ok && logical != nil {
		switch logical.Type() {
		case avro.Date:
			parsed, err := time.Parse(time.DateOnly, text)
			if err != nil {
				return 0, errors.New("expected a date YYYY-MM-DD")
			}
			return parsed.Unix() / 86400, nil
		case avro.TimestampMillis, avro.TimestampMicros, avro.LocalTimestampMillis, avro.LocalTimestampMicros:
			parsed, err := time.Parse(time.RFC3339Nano, text)
			if err != nil {
				parsed, err = time.Parse(localLayout, text)
			}
			if err != nil {
				return 0, errors.New("expected an RFC 3339 time")
			}
			if logical.Type() == avro.TimestampMicros || logical.Type() == avro.LocalTimestampMicros {
				return parsed.UnixMicro(), nil
			}
			return parsed.UnixMilli(), nil
		}
	}
	var number json.Number
	switch typed := value.(type) {
	case json.Number:
		number = typed
	case float64:
		number = json.Number(strconv.FormatFloat(typed, 'f', -1, 64))
	default:
		return 0, fmt.Errorf("expected an integer, got %s", jsonKind(value))
	}
	parsed, err := number.Int64()
	if err != nil {
		return 0, fmt.Errorf("expected an integer, got %s", number)
	}
	return parsed, nil
}

func bytesOf(schema avro.Schema, value any) ([]byte, error) {
	if decimal, ok := logicalOf(schema).(*avro.DecimalLogicalSchema); ok {
		var text string
		switch typed := value.(type) {
		case string:
			text = typed
		case json.Number:
			text = typed.String()
		default:
			return nil, fmt.Errorf("expected a decimal, got %s", jsonKind(value))
		}
		rat, ok := new(big.Rat).SetString(text)
		if !ok {
			return nil, fmt.Errorf("%q is not a decimal", text)
		}
		scaled := new(big.Rat).Mul(rat, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimal.Scale())), nil)))
		if !scaled.IsInt() {
			return nil, fmt.Errorf("%s has more than %d decimal places", text, decimal.Scale())
		}
		chunk := twosComplement(scaled.Num())
		if fixed, ok := schema.(*avro.FixedSchema); ok {
			if len(chunk) > fixed.Size() {
				return nil, fmt.Errorf("%s does not fit %d bytes", text, fixed.Size())
			}
			pad := byte(0)
			if scaled.Num().Sign() < 0 {
				pad = 0xff
			}
			chunk = append(bytes.Repeat([]byte{pad}, fixed.Size()-len(chunk)), chunk...)
		}
		return chunk, nil
	}
	text, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("expected base64 bytes, got %s", jsonKind(value))
	}
	chunk, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return nil, errors.New("expected base64 bytes")
	}
	return chunk, nil
}

// twosComplement is the shortest big-endian two's complement of n.
func twosComplement(n *big.Int) []byte {
	if n.Sign() >= 0 {
		chunk := n.Bytes()
		if len(chunk) == 0 || chunk[0]&0x80 != 0 {
			chunk = append([]byte{0}, chunk...)
		}
		return chunk
	}
	size := (n.BitLen() + 8) / 8
	value := new(big.Int).Add(n, new(big.Int).Lsh(big.NewInt(1), uint(size*8)))
	chunk := value.FillBytes(make([]byte, size))
	return chunk
}

// defaultJSON turns a field default, as hamba/avro parsed it, into the JSON
// form the writer takes.
func defaultJSON(value any) any {
	switch typed := value.(type) {
	case int:
		return json.Number(strconv.Itoa(typed))
	case int32:
		return json.Number(strconv.FormatInt(int64(typed), 10))
	case int64:
		return json.Number(strconv.FormatInt(typed, 10))
	case float32:
		return json.Number(strconv.FormatFloat(float64(typed), 'g', -1, 32))
	case float64:
		return json.Number(strconv.FormatFloat(typed, 'g', -1, 64))
	case []byte:
		return base64.StdEncoding.EncodeToString(typed)
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = defaultJSON(item)
		}
		return result
	case []any:
		result := make([]any, len(typed))
		for index, item := range typed {
			result[index] = defaultJSON(item)
		}
		return result
	}
	if value == avro.NoDefault {
		return nil
	}
	return value
}

// AvroToJSON decodes Avro binary data (no header) to JSON in schema order.
func AvroToJSON(schema avro.Schema, data []byte) ([]byte, error) { return avroToJSON(schema, data) }

// JSONToAvro encodes JSON with an Avro schema to Avro binary data.
func JSONToAvro(schema avro.Schema, data []byte) ([]byte, error) { return jsonToAvro(schema, data) }
