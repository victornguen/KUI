package kafka_test

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	. "github.com/victornguen/KUI/internal/kafka"
)

func sample() Record {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"Tester@Example.com"}`))
	return Record{
		Partition: 2,
		Offset:    41,
		Timestamp: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC),
		Key:       []byte("dialog-1"),
		Value:     []byte(`{"event_type":"ANSWER","data":{"user_id":"a@b.ru","items":[{"n":5}],"ok":true,"none":null}}`),
		Headers: []Header{
			{Key: "Source", Value: []byte("kui-demo")},
			{Key: "token", Value: []byte("Bearer aGVhZGVy." + payload + "." + Redacted)},
			{Key: "bin", Value: []byte{0xff, 0xfe}},
		},
	}
}

func TestFilterMatches(t *testing.T) {
	for query, want := range map[string]bool{
		``:                               true,
		`answer`:                         true,
		`"demo dialog"`:                  false,
		`demo dialog`:                    true,
		`DIALOG-1`:                       true,
		`tester@example.com`:             true,
		`missing`:                        false,
		`-missing`:                       true,
		`NOT answer`:                     false,
		`missing OR answer`:              true,
		`missing AND answer`:             false,
		`(missing OR answer) dialog`:     true,
		`key=dialog-1`:                   true,
		`key=Dialog-1`:                   false,
		`key:DIALOG`:                     true,
		`key!=dialog-1`:                  false,
		`key~^dialog-\d$`:                true,
		`key:*`:                          true,
		`value:"event_type"`:             true,
		`header:kui`:                     true,
		`header.source=kui-demo`:         true,
		`header.SOURCE:demo`:             true,
		`header.source:*`:                true,
		`header.absent:*`:                false,
		`-header.absent:*`:               true,
		`header.token:tester@`:           true,
		`header.bin:*`:                   true,
		`header.bin:x`:                   false,
		`value.event_type=ANSWER`:        true,
		`value.data.user_id:"@B.RU"`:     true,
		`value.data.items.0.n>=5`:        true,
		`value.data.items.0.n>5`:         false,
		`value.data.items.1.n:*`:         false,
		`value.data.ok=true`:             true,
		`value.data.none:*`:              false,
		`value.data:*`:                   true,
		`partition=2`:                    true,
		`partition:2 offset>40`:          true,
		`offset<=40`:                     false,
		`offset!=41`:                     false,
		`timestamp>=2026-12-08`:          true,
		`timestamp<2026-12-08T10:00:00Z`: false,
		`time=1796724000000`:             true,
		`key=""`:                         false,
		`header.source="kui-demo"`:       true,
		`"a:b"`:                          false,
		`key:dialog OR`:                  false,
	} {
		t.Run(query, func(t *testing.T) {
			filter, err := ParseFilter(query)
			if query == `key:dialog OR` {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, want, filter.Match(sample()))
		})
	}
}

func TestFilterSkipsBinaryForText(t *testing.T) {
	filter, err := ParseFilter(`value:a`)
	require.NoError(t, err)
	assert.False(t, filter.Match(Record{Value: []byte{0xff, 'a'}}))
	filter, err = ParseFilter(`value.x:*`)
	require.NoError(t, err)
	assert.False(t, filter.Match(Record{Value: []byte(`{"x":1} trailing`)}))
}

func TestQuotedLiteral(t *testing.T) {
	filter, err := ParseFilter(`"say \"hi\" \\ (x) OR -y a:b"`)
	require.NoError(t, err)
	assert.True(t, filter.Match(Record{Value: []byte(`say "hi" \ (x) or -y a:b!`)}))
	assert.False(t, filter.Match(Record{Value: []byte(`say hi`)}))

	filter, err = ParseFilter(`value~"\d{3}"`)
	require.NoError(t, err)
	assert.True(t, filter.Match(Record{Value: []byte(`code 404`)}))
}

func TestParseErrors(t *testing.T) {
	for query, position := range map[string]int{
		`nope:1`:         1,
		`http://x`:       1,
		`key:a "open`:    7,
		`(key:a`:         7,
		`key:a)`:         6,
		`key:`:           1,
		`key~(`:          1,
		`offset>x`:       1,
		`timestamp>soon`: 1,
		`value..a:1`:     1,
		`header.:x`:      1,
		`OR`:             1,
		`key:a AND`:      10,
		`NOT`:            4,
		`partition~1`:    1,
	} {
		t.Run(query, func(t *testing.T) {
			_, err := ParseFilter(query)
			var queryError *QueryError
			require.ErrorAs(t, err, &queryError)
			assert.Equal(t, position, queryError.Position, queryError.Message)
		})
	}
}

func TestParseRejectsDeepNesting(t *testing.T) {
	_, err := ParseFilter(strings.Repeat("(", 40) + "a")
	require.Error(t, err)
}

func TestKeepBoundsMatches(t *testing.T) {
	var records []Record
	for offset := range int64(1000) {
		records = Keep(append(records, Record{Offset: offset, Timestamp: time.Unix(offset, 0)}), FromEnd, 10)
		require.Less(t, len(records), 20)
	}
	records = Arrange(records, FromEnd, 10)
	assert.Equal(t, int64(999), records[0].Offset)
	assert.Equal(t, int64(990), records[9].Offset)
}

func TestRoundsGoFromNewestBackwards(t *testing.T) {
	windows := map[int32]Span{0: {Start: 0, Stop: 1000}, 1: {Start: 900, Stop: 1000}}

	rounds := Rounds(windows, FromEnd, true)
	require.Len(t, rounds, 3)
	assert.Equal(t, map[int32]Span{0: {Start: 744, Stop: 1000}, 1: {Start: 900, Stop: 1000}}, rounds[0])
	assert.Equal(t, map[int32]Span{0: {Start: 232, Stop: 744}}, rounds[1])
	assert.Equal(t, map[int32]Span{0: {Start: 0, Stop: 232}}, rounds[2])

	assert.Equal(t, []map[int32]Span{windows}, Rounds(windows, FromEnd, false))
	assert.Equal(t, []map[int32]Span{windows}, Rounds(windows, FromBeginning, true))
	assert.Empty(t, Rounds(map[int32]Span{}, FromEnd, true))
}
