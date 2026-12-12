package kafka

import "testing"

func TestMaskRow(t *testing.T) {
	masker, err := NewMasker(MaskingConfig{Fields: []string{"password", "card.*"}})
	if err != nil {
		t.Fatal(err)
	}
	row, masked := masker.MaskRow([]string{"ID", "PASSWORD", "PROFILE", "CARD_NO"}, []byte(`[1,"secret",{"name":"a","password":"p"},null]`))
	if !masked || string(row) != `[1,"***",{"name":"a","password":"***"},null]` {
		t.Fatalf("%s %v", row, masked)
	}
	same, masked := masker.MaskRow([]string{"ID"}, []byte(`[1]`))
	if masked || string(same) != `[1]` {
		t.Fatalf("%s", same)
	}
}
