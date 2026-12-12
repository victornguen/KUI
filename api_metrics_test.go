package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBusiestTopicsLeaveOutInternal(t *testing.T) {
	all := map[string][]float64{"orders": {1, 2}, "_confluent-ksql-x-repartition": {9, 9}, "__consumer_offsets": {5, 5}}
	names := func(items []series) []string {
		result := []string{}
		for _, item := range items {
			result = append(result, item.Name)
		}
		return result
	}
	assert.Equal(t, []string{"orders"}, names(topOf(withoutInternal(all, ""), "", byTotal)))
	assert.Equal(t, []string{"__consumer_offsets", "orders"}, names(topOf(withoutInternal(all, "__consumer_offsets"), "__consumer_offsets", byTotal)),
		"an internal topic's own Activity tab still has its series")
	assert.Len(t, all, 3, "the input is left alone")
}
