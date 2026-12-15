package kafka

import (
	"slices"
	"testing"
)

func TestSeedBrokers(t *testing.T) {
	got := seedBrokers([]string{"a:9093, b:9093", "c:9093", " ", ""})
	if want := []string{"a:9093", "b:9093", "c:9093"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
