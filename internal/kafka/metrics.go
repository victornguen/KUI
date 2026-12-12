package kafka

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Metrics come from the Kafka protocol alone, no JMX: a sampler lists the end
// offsets of all topics and the lag of all groups at an interval and keeps a
// short history. Messages per second are end offset deltas between samples.

// Sample is one round of the sampler.
type Sample struct {
	At time.Time
	// Ends is the sum of the end offsets of each topic.
	Ends map[string]int64
	// Lag is the lag of each group per topic; nil when groups failed.
	Lag map[string]map[string]int64
	// Health is the partition and broker state; nil when metadata failed.
	Health *ClusterInfo
	Err    string
}

type history struct {
	mu      sync.Mutex
	samples []Sample
	keep    int
}

func (h *history) add(sample Sample) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.samples = append(h.samples, sample)
	if len(h.samples) > h.keep {
		h.samples = slices.Delete(h.samples, 0, len(h.samples)-h.keep)
	}
}

func (h *history) all() []Sample {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.samples)
}

// StartSampling samples every cluster at the interval, keeping the last keep
// samples, until ctx ends. The first sample is taken at once.
func (c *Clusters) StartSampling(ctx context.Context, interval time.Duration, keep int) {
	for _, name := range c.names {
		cluster := c.clusters[name]
		cluster.history = &history{keep: max(keep, 2)}
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				cluster.history.add(c.sample(ctx, name))
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
}

func (c *Clusters) sample(ctx context.Context, name string) Sample {
	cluster := c.clusters[name]
	sample := Sample{At: time.Now(), Ends: map[string]int64{}}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	ends, err := cluster.admin.ListEndOffsets(ctx)
	if err != nil {
		sample.Err = err.Error()
		return sample
	}
	ends.Each(func(offset kadm.ListedOffset) {
		if offset.Err == nil {
			sample.Ends[offset.Topic] += offset.Offset
		}
	})
	if info, err := c.Cluster(ctx, name); err == nil {
		sample.Health = &info
	}
	if groups, err := c.Groups(ctx, name); err == nil {
		sample.Lag = make(map[string]map[string]int64, len(groups))
		for _, group := range groups {
			if group.Error == "" {
				sample.Lag[group.Name] = group.TopicLag
			}
		}
	}
	return sample
}

// Samples returns the sampled history of a cluster, oldest first; nil when
// sampling is off.
func (c *Clusters) Samples(name string) ([]Sample, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	if cluster.history == nil {
		return nil, nil
	}
	return cluster.history.all(), nil
}

// Rates turns two samples into messages per second per topic. A topic that
// is new or was recreated (its offsets went down) counts as 0.
func Rates(previous, current Sample) map[string]float64 {
	seconds := current.At.Sub(previous.At).Seconds()
	rates := make(map[string]float64, len(current.Ends))
	for topic, end := range current.Ends {
		before, ok := previous.Ends[topic]
		if !ok || end < before || seconds <= 0 {
			rates[topic] = 0
			continue
		}
		rates[topic] = float64(end-before) / seconds
	}
	return rates
}
