package main

import (
	"cmp"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/victornguen/KUI/internal/kafka"
)

// MetricsConfig sets the sampler behind the charts and the Prometheus endpoint.
type MetricsConfig struct {
	// Disabled turns sampling off: no charts and no /metrics.
	Disabled bool `yaml:"disabled"`
	// Interval between samples, 30s by default.
	Interval time.Duration `yaml:"interval"`
	// History is how many samples are kept, 120 by default (an hour at 30s).
	History int `yaml:"history"`
	// PrometheusListen serves /metrics on this address, e.g. ":9308". It has
	// no login, so it is a separate address: keep it inside the network.
	PrometheusListen string `yaml:"prometheusListen"`
}

const topSeries = 8

type series struct {
	Name   string    `json:"name"`
	Values []float64 `json:"values"`
}

type healthPoint struct {
	Brokers         int `json:"brokers"`
	UnderReplicated int `json:"underReplicated"`
	Offline         int `json:"offline"`
}

// clusterMetrics answers the charts: messages per second of the cluster and
// of the busiest topics, and the lag of the groups that lag most. ?topic= and
// ?group= add those to the answer.
func (a *api) clusterMetrics(w http.ResponseWriter, r *http.Request) {
	samples, err := a.clusters.Samples(r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	result := map[string]any{"enabled": samples != nil, "times": []int64{}, "messagesPerSecond": []float64{}, "topics": []series{}, "groups": []series{}}
	if len(samples) < 2 {
		writeJSON(w, http.StatusOK, result)
		return
	}
	query := r.URL.Query()
	times := make([]int64, 0, len(samples)-1)
	total := make([]float64, 0, len(samples)-1)
	perTopic := map[string][]float64{}
	perGroup := map[string][]float64{}
	health := make([]*healthPoint, 0, len(samples)-1)
	for index := 1; index < len(samples); index++ {
		step := len(times)
		times = append(times, samples[index].At.UnixMilli())
		rates := kafka.Rates(samples[index-1], samples[index])
		sum := 0.0
		for topic, rate := range rates {
			sum += rate
			values := perTopic[topic]
			if values == nil {
				values = make([]float64, step, len(samples)-1)
			}
			perTopic[topic] = append(values, round(rate))
		}
		total = append(total, round(sum))
		for group, topics := range samples[index].Lag {
			lag := int64(0)
			for _, value := range topics {
				lag += value
			}
			values := perGroup[group]
			if values == nil {
				values = make([]float64, step, len(samples)-1)
			}
			perGroup[group] = append(values, float64(lag))
		}
		var point *healthPoint
		if info := samples[index].Health; info != nil {
			point = &healthPoint{Brokers: len(info.Brokers), UnderReplicated: info.UnderReplicated, Offline: info.Offline}
		}
		health = append(health, point)
		// Topics and groups gone in this sample are padded to the same length.
		for name, values := range perTopic {
			if len(values) <= step {
				perTopic[name] = append(values, 0)
			}
		}
		for name, values := range perGroup {
			if len(values) <= step {
				perGroup[name] = append(values, 0)
			}
		}
	}
	result["times"], result["messagesPerSecond"], result["health"] = times, total, health
	result["intervalSeconds"] = samples[len(samples)-1].At.Sub(samples[len(samples)-2].At).Seconds()
	internal := func(topic string) bool { return a.clusters.Internal(r.PathValue("cluster"), topic) }
	result["topics"] = topOf(withoutInternal(perTopic, query.Get("topic"), internal), query.Get("topic"), byTotal)
	result["groups"] = topOf(perGroup, query.Get("group"), byLast)
	rates := map[string]float64{}
	for topic, values := range perTopic {
		rates[topic] = values[len(values)-1]
	}
	result["topicRates"] = rates
	writeJSON(w, http.StatusOK, result)
}

// withoutInternal leaves out internal topics (_schemas, ksqlDB repartitions and
// the like) as the topic list does, unless one is asked for by name.
func withoutInternal(all map[string][]float64, wanted string, internal func(string) bool) map[string][]float64 {
	result := maps.Clone(all)
	maps.DeleteFunc(result, func(name string, _ []float64) bool { return name != wanted && internal(name) })
	return result
}

func round(value float64) float64 { return float64(int64(value*100+0.5)) / 100 }

// byTotal ranks topics by messages over the whole window; last ranks groups by
// their lag now (byLast).
func byTotal(values []float64) float64 {
	sum := 0.0
	for _, value := range values {
		sum += value
	}
	return sum
}

func byLast(values []float64) float64 { return values[len(values)-1] }

// topOf picks the series ranked highest, leaving out those that are all zero,
// plus the wanted one.
func topOf(all map[string][]float64, wanted string, rank func([]float64) float64) []series {
	items := make([]series, 0, len(all))
	for name, values := range all {
		if name == wanted || slices.ContainsFunc(values, func(value float64) bool { return value != 0 }) {
			items = append(items, series{Name: name, Values: values})
		}
	}
	slices.SortFunc(items, func(a, b series) int {
		return cmp.Or(cmp.Compare(rank(b.Values), rank(a.Values)), cmp.Compare(a.Name, b.Name))
	})
	top := items[:min(topSeries, len(items))]
	if wanted != "" && !slices.ContainsFunc(top, func(item series) bool { return item.Name == wanted }) {
		if index := slices.IndexFunc(items, func(item series) bool { return item.Name == wanted }); index >= 0 {
			top = append(slices.Clone(top), items[index])
		}
	}
	return top
}

func prometheusMux(clusters *kafka.Clusters) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", prometheus(clusters))
	return mux
}

// prometheus writes the latest sample of every cluster in the Prometheus text
// format.
func prometheus(clusters *kafka.Clusters) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var out strings.Builder
		help := func(name, kind, text string) {
			fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s %s\n", name, text, name, kind)
		}
		type line struct {
			labels string
			value  float64
		}
		metrics := map[string][]line{}
		for _, name := range clusters.Names() {
			samples, _ := clusters.Samples(name)
			if len(samples) == 0 {
				continue
			}
			last := samples[len(samples)-1]
			cluster := `cluster="` + escapeLabel(name) + `"`
			up := 1.0
			if last.Err != "" {
				up = 0
			}
			metrics["kui_cluster_up"] = append(metrics["kui_cluster_up"], line{cluster, up})
			if info := last.Health; info != nil {
				metrics["kafka_brokers"] = append(metrics["kafka_brokers"], line{cluster, float64(len(info.Brokers))})
				metrics["kafka_topics"] = append(metrics["kafka_topics"], line{cluster, float64(info.Topics)})
				metrics["kafka_partitions"] = append(metrics["kafka_partitions"], line{cluster, float64(info.Partitions)})
				metrics["kafka_partitions_under_replicated"] = append(metrics["kafka_partitions_under_replicated"], line{cluster, float64(info.UnderReplicated)})
				metrics["kafka_partitions_offline"] = append(metrics["kafka_partitions_offline"], line{cluster, float64(info.Offline)})
				for _, broker := range info.Brokers {
					labels := cluster + `,broker="` + strconv.Itoa(int(broker.ID)) + `"`
					metrics["kafka_broker_leader_partitions"] = append(metrics["kafka_broker_leader_partitions"], line{labels, float64(broker.Leaders)})
					if broker.Size >= 0 {
						metrics["kafka_broker_log_size_bytes"] = append(metrics["kafka_broker_log_size_bytes"], line{labels, float64(broker.Size)})
					}
				}
			}
			for _, topic := range sortedKeys(last.Ends) {
				labels := cluster + `,topic="` + escapeLabel(topic) + `"`
				metrics["kafka_topic_end_offsets"] = append(metrics["kafka_topic_end_offsets"], line{labels, float64(last.Ends[topic])})
			}
			for _, group := range sortedKeys(last.Lag) {
				for _, topic := range sortedKeys(last.Lag[group]) {
					labels := cluster + `,group="` + escapeLabel(group) + `",topic="` + escapeLabel(topic) + `"`
					metrics["kafka_consumergroup_lag"] = append(metrics["kafka_consumergroup_lag"], line{labels, float64(last.Lag[group][topic])})
				}
			}
		}
		descriptions := []struct{ name, kind, text string }{
			{"kui_cluster_up", "gauge", "1 when the last sample of the cluster succeeded."},
			{"kafka_brokers", "gauge", "Brokers in the cluster metadata."},
			{"kafka_topics", "gauge", "Topics, internal ones included."},
			{"kafka_partitions", "gauge", "Partitions of all topics."},
			{"kafka_partitions_under_replicated", "gauge", "Partitions with fewer in-sync replicas than replicas."},
			{"kafka_partitions_offline", "gauge", "Partitions without a leader."},
			{"kafka_broker_leader_partitions", "gauge", "Partitions the broker leads."},
			{"kafka_broker_log_size_bytes", "gauge", "Bytes in the broker's log directories."},
			{"kafka_topic_end_offsets", "counter", "Sum of the end offsets of the topic's partitions: rate() is messages per second."},
			{"kafka_consumergroup_lag", "gauge", "Messages the group has yet to consume from the topic."},
		}
		for _, description := range descriptions {
			lines := metrics[description.name]
			if len(lines) == 0 {
				continue
			}
			help(description.name, description.kind, description.text)
			for _, item := range lines {
				fmt.Fprintf(&out, "%s{%s} %s\n", description.name, item.labels, strconv.FormatFloat(item.value, 'g', -1, 64))
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(out.String()))
	})
}

func escapeLabel(value string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(value)
}

func sortedKeys[V any](items map[string]V) []string {
	keys := make([]string, 0, len(items))
	for key := range items {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
