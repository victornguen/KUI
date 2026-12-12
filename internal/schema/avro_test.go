package schema

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"
)

const richSchema = `{"type":"record","name":"Rich","namespace":"demo","fields":[
 {"name":"zeta","type":"int"},
 {"name":"alpha","type":["null","string"],"default":null},
 {"name":"choice","type":["int","string",{"type":"record","name":"Point","fields":[{"name":"x","type":"double"}]}]},
 {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
 {"name":"day","type":{"type":"int","logicalType":"date"}},
 {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
 {"name":"debt","type":{"type":"fixed","name":"Debt","size":4,"logicalType":"decimal","precision":8,"scale":1}},
 {"name":"raw","type":"bytes"},
 {"name":"kind","type":{"type":"enum","name":"Kind","symbols":["A","B"]}},
 {"name":"tags","type":{"type":"array","items":"string"}},
 {"name":"counts","type":{"type":"map","values":"long"}},
 {"name":"ratio","type":"float"},
 {"name":"flag","type":"boolean","default":true}
]}`

func TestAvroRoundTrip(t *testing.T) {
	schema := avro.MustParse(richSchema)
	input := `{"zeta":-3,"alpha":"a","choice":{"Point":{"x":1.5}},"at":"2023-11-14T22:13:20.123Z","day":"2024-02-29",` +
		`"price":"-12.34","debt":"-0.5","raw":"AAH/","kind":"B","tags":["x","y"],"counts":{"k":5},"ratio":0.25}`
	encoded, err := jsonToAvro(schema, []byte(input))
	if err != nil {
		t.Fatal(err)
	}
	// hamba/avro reads what we write.
	var native map[string]any
	if err := avro.Unmarshal(schema, encoded, &native); err != nil {
		t.Fatalf("hamba: %v", err)
	}
	if native["zeta"] != -3 || native["kind"] != "B" || native["price"].(interface{ FloatString(int) string }).FloatString(2) != "-12.34" {
		t.Fatalf("hamba read %v", native)
	}
	decoded, err := avroToJSON(schema, encoded)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"zeta":-3,"alpha":"a","choice":{"x":1.5},"at":"2023-11-14T22:13:20.123Z","day":"2024-02-29","price":"-12.34",` +
		`"debt":"-0.5","raw":"AAH/","kind":"B","tags":["x","y"],"counts":{"k":5},"ratio":0.25,"flag":true}`
	if string(decoded) != want {
		t.Fatalf("decoded\n%s\nwant\n%s", decoded, want)
	}
	// The decoded form encodes to the same bytes: edit and resend is lossless.
	again, err := jsonToAvro(schema, decoded)
	if err != nil || string(again) != string(encoded) {
		t.Fatalf("re-encode differs: %v", err)
	}
	// Plain union values pick the first branch that fits.
	plain := strings.Replace(input, `{"Point":{"x":1.5}}`, `"text"`, 1)
	if encoded, err = jsonToAvro(schema, []byte(plain)); err != nil {
		t.Fatal(err)
	}
	if decoded, _ = avroToJSON(schema, encoded); !strings.Contains(string(decoded), `"choice":"text"`) {
		t.Fatalf("plain union: %s", decoded)
	}
}

func TestAvroErrors(t *testing.T) {
	schema := avro.MustParse(richSchema)
	for input, want := range map[string]string{
		`{"zeta":1}`:            "choice: required",
		`{"zeta":3000000000}`:   "zeta: 3000000000 does not fit an int",
		`[1]`:                   "expected record, got an array",
		`{"zeta":1} {"zeta":2}`: "more than one value",
	} {
		if _, err := jsonToAvro(schema, []byte(input)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", input, err, want)
		}
	}
	encoded, err := jsonToAvro(avro.MustParse(`{"type":"array","items":"null"}`), []byte(`[null,null]`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := avroToJSON(avro.MustParse(`"long"`), []byte{}); err == nil {
		t.Error("empty data decoded")
	}
	if _, err := avroToJSON(avro.MustParse(`"int"`), []byte{2, 2}); err == nil || !strings.Contains(err.Error(), "left") {
		t.Errorf("trailing bytes: %v", err)
	}
	// A huge count of zero-byte items stops at the item limit.
	if _, err := avroToJSON(avro.MustParse(`{"type":"array","items":"null"}`), []byte{0xfe, 0xff, 0xff, 0xff, 0x0f}); err == nil {
		t.Error("billions of nulls decoded")
	}
	if decoded, _ := avroToJSON(avro.MustParse(`{"type":"array","items":"null"}`), encoded); string(decoded) != `[null,null]` {
		t.Errorf("nulls: %s", decoded)
	}
	if !json.Valid([]byte(`[null,null]`)) {
		t.Fatal()
	}
}

func TestAvroLimits(t *testing.T) {
	// Each level is a union of two records holding the next level: trying
	// branches doubles the work per level.
	// Later levels name the earlier records, so the text stays linear.
	schemaText := `"long"`
	value := `1`
	var definitions []string
	for level := range 30 {
		name := "L" + strconv.Itoa(level)
		definitions = append(definitions,
			`{"type":"record","name":"`+name+`a","fields":[{"name":"v","type":`+schemaText+`}]}`,
			`{"type":"record","name":"`+name+`b","fields":[{"name":"v","type":`+schemaText+`}]}`)
		schemaText = `["` + name + `a","` + name + `b"]`
		value = `{"v":` + value + `}`
	}
	schemaText = `[` + strings.Join(definitions, ",") + `]`
	// The union of all definitions; the top level is the last pair.
	all := avro.MustParse(schemaText).(*avro.UnionSchema).Types()
	deep, err := avro.NewUnionSchema([]avro.Schema{all[len(all)-2], all[len(all)-1]})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jsonToAvro(deep, []byte(strings.Replace(value, "1", `"x"`, 1))); err == nil || !strings.Contains(err.Error(), "too complex") {
		t.Fatalf("nested unions: %v", err)
	}
	if _, err := jsonToAvro(deep, []byte(value)); err != nil {
		t.Fatalf("a fitting value: %v", err)
	}

	// Records of nulls take no bytes but many characters of JSON.
	var fields []string
	for index := range 200 {
		fields = append(fields, `{"name":"f`+strconv.Itoa(index)+`","type":"null"}`)
	}
	wide := avro.MustParse(`{"type":"array","items":{"type":"record","name":"N","fields":[` + strings.Join(fields, ",") + `]}}`)
	if _, err := avroToJSON(wide, []byte{0xfe, 0xff, 0x7f, 0}); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("wide nulls: %v", err)
	}
}
