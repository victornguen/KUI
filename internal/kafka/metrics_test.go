package kafka

import (
	"testing"
	"time"
)

func TestRates(t *testing.T) {
	at := time.Unix(1000, 0)
	previous := Sample{At: at, Ends: map[string]int64{"orders": 100, "recreated": 500}}
	current := Sample{At: at.Add(10 * time.Second), Ends: map[string]int64{"orders": 150, "recreated": 3, "new": 40}}
	rates := Rates(previous, current)
	if rates["orders"] != 5 || rates["recreated"] != 0 || rates["new"] != 0 || len(rates) != 3 {
		t.Fatalf("rates = %v", rates)
	}
	history := &history{keep: 2}
	for index := range 5 {
		history.add(Sample{At: at.Add(time.Duration(index) * time.Second)})
	}
	if samples := history.all(); len(samples) != 2 || samples[1].At != at.Add(4*time.Second) {
		t.Fatalf("history = %v", samples)
	}
}
