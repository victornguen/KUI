package kafka_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	. "github.com/victornguen/KUI/internal/kafka"
)

func TestWindow(t *testing.T) {
	partition := Partition{ID: 0, Low: 100, High: 180}
	for name, tc := range map[string]struct {
		from        From
		requested   int64
		limit       int64
		start, stop int64
	}{
		"end takes last limit":          {FromEnd, 0, 50, 130, 180},
		"end is clamped to low":         {FromEnd, 0, 500, 100, 180},
		"beginning starts at low":       {FromBeginning, 0, 50, 100, 150},
		"offset inside log":             {FromOffset, 170, 50, 170, 180},
		"offset below log start":        {FromOffset, 5, 10, 100, 110},
		"offset past high is empty":     {FromOffset, 999, 10, 180, 180},
		"timestamp at end offset empty": {FromTimestamp, 180, 10, 180, 180},
	} {
		t.Run(name, func(t *testing.T) {
			start, stop := Window(partition, tc.from, tc.requested, tc.limit)
			assert.Equal(t, [2]int64{tc.start, tc.stop}, [2]int64{start, stop})
		})
	}
}

func TestArrangeEndKeepsNewestAcrossPartitions(t *testing.T) {
	at := func(second int) time.Time { return time.Unix(int64(second), 0) }
	records := []Record{
		{Partition: 0, Offset: 1, Timestamp: at(1)},
		{Partition: 1, Offset: 7, Timestamp: at(4)},
		{Partition: 0, Offset: 2, Timestamp: at(3)},
		{Partition: 1, Offset: 6, Timestamp: at(2)},
	}

	newest := Arrange(append([]Record(nil), records...), FromEnd, 3)
	assert.Equal(t, []int64{7, 2, 6}, offsets(newest))

	oldest := Arrange(append([]Record(nil), records...), FromBeginning, 2)
	assert.Equal(t, []int64{1, 6}, offsets(oldest))
}

func offsets(records []Record) []int64 {
	result := make([]int64, 0, len(records))
	for _, record := range records {
		result = append(result, record.Offset)
	}
	return result
}

func TestEncodePayload(t *testing.T) {
	assert.Nil(t, EncodePayload(nil))

	text := EncodePayload([]byte("héllo wörld"))
	require.NotNil(t, text.Text)
	assert.Equal(t, "héllo wörld", *text.Text)
	assert.Nil(t, text.Base64)

	empty := EncodePayload([]byte{})
	require.NotNil(t, empty.Text)
	assert.Empty(t, *empty.Text)

	binary := EncodePayload([]byte{0xff, 0x00, 0xfe})
	assert.Nil(t, binary.Text)
	require.NotNil(t, binary.Base64)
	assert.Equal(t, "/wD+", *binary.Base64)
}

func TestRedactHeaders(t *testing.T) {
	const jwt = "eyJhbGciOiJSUzI1NiJ9.eyJlbWFpbCI6InVzZXJAZXhhbXBsZS5jb20ifQ.c2lnbmF0dXJl"
	const kept = "eyJhbGciOiJSUzI1NiJ9.eyJlbWFpbCI6InVzZXJAZXhhbXBsZS5jb20ifQ." + Redacted
	headers := []Header{
		{Key: "token", Value: []byte("Bearer " + jwt)},
		{Key: "Authorization", Value: []byte(jwt)},
		{Key: "TOKEN", Value: []byte("opaque-secret")},
		{Key: "source", Value: []byte(jwt)},
		{Key: "token", Value: []byte("c2VjcmV0.cGFydA.dGFpbA")},
	}

	masker, err := NewMasker(MaskingConfig{})
	require.NoError(t, err)
	redacted := masker.Apply(Record{Headers: headers}).Headers

	assert.Equal(t, "Bearer "+kept, string(redacted[0].Value))
	assert.Equal(t, kept, string(redacted[1].Value))
	assert.Equal(t, Redacted, string(redacted[2].Value))
	assert.Equal(t, jwt, string(redacted[3].Value), "other headers are untouched")
	assert.Equal(t, Redacted, string(redacted[4].Value), "dotted base64 that is not a JWT is hidden entirely")
	assert.Equal(t, "Bearer "+jwt, string(headers[0].Value), "the source slice is untouched")
	assert.True(t, redacted[0].Masked)
	assert.False(t, redacted[3].Masked)
}

func TestMaskFields(t *testing.T) {
	masker, err := NewMasker(MaskingConfig{Headers: []string{"x-api-.*"}, Fields: []string{"password", "card.*"}})
	require.NoError(t, err)

	record := masker.Apply(Record{
		Key:     []byte(`{"user":"a"}`),
		Value:   []byte(`{"z":1,"Password":"p<&>","nested":[{"cardNumber":{"n":"4111"}}],"note":"a<b"}`),
		Headers: []Header{{Key: "X-API-Key", Value: []byte("k")}, {Key: "token", Value: []byte("t")}},
	})

	assert.JSONEq(t, `{"z":1,"Password":"***","nested":[{"cardNumber":"***"}],"note":"a<b"}`, string(record.Value))
	assert.True(t, strings.HasPrefix(string(record.Value), `{"z":1,"Password"`), "key order is kept")
	assert.Contains(t, string(record.Value), `"a<b"`, "no HTML escaping")
	assert.Equal(t, `{"user":"a"}`, string(record.Key), "JSON without matching fields is untouched")
	assert.Equal(t, Redacted, string(record.Headers[0].Value))
	assert.Equal(t, "t", string(record.Headers[1].Value), "custom header patterns replace the defaults")

	padded := masker.Apply(Record{Value: []byte("\xef\xbb\xbf \n{\"password\":\"x\"}")})
	assert.JSONEq(t, `{"password":"***"}`, string(padded.Value), "leading BOM and whitespace do not skip masking")
	nested := masker.Apply(Record{Value: []byte(`{"payload":"{\"password\":\"x\",\"a\":1}"}`)})
	assert.JSONEq(t, `{"payload":"{\"password\":\"***\",\"a\":1}"}`, string(nested.Value), "JSON inside strings is masked")

	plain := masker.Apply(Record{Value: []byte("password=secret")})
	assert.Equal(t, "password=secret", string(plain.Value), "non-JSON values are untouched")

	_, err = NewMasker(MaskingConfig{Fields: []string{"("}})
	require.Error(t, err)
}

func TestParseTime(t *testing.T) {
	fromMillis, err := ParseTime("1700000000123")
	require.NoError(t, err)
	assert.Equal(t, int64(1700000000123), fromMillis.UnixMilli())

	fromRFC, err := ParseTime("2026-01-02T03:04:05Z")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), fromRFC.UTC())

	_, err = ParseTime("yesterday")
	require.Error(t, err)
}
