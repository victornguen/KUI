package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/victornguen/KUI/internal/kafka"
)

const (
	tailBatchEvery = 500 * time.Millisecond
	// tailBatchLimit caps messages per batch; the rest are counted as skipped,
	// so a busy topic cannot flood the browser.
	tailBatchLimit = 200
	tailKeepAlive  = 15 * time.Second
)

// tail streams new messages as server-sent events: {"items":[...],"skipped":N}
// every half second while there are any, and an "error" event if Kafka fails.
func (a *api) tail(w http.ResponseWriter, r *http.Request) {
	partition := kafka.AllPartitions
	if raw := r.URL.Query().Get("partition"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || parsed < 0 {
			writeError(w, http.StatusBadRequest, "partition: expected a non-negative integer")
			return
		}
		partition = int32(parsed)
	}
	q := r.URL.Query().Get("q")
	if len(q) > 2000 {
		writeError(w, http.StatusBadRequest, "q: too long")
		return
	}
	filter, err := kafka.ParseFilter(q)
	if err != nil {
		writeError(w, http.StatusBadRequest, "q: "+err.Error())
		return
	}
	select {
	case a.tails <- struct{}{}:
		defer func() { <-a.tails }()
	default:
		writeError(w, http.StatusTooManyRequests, "too many live tails are open; close one and retry")
		return
	}
	records, wait, err := a.clusters.Tail(r.Context(), r.PathValue("cluster"), r.PathValue("topic"), partition)
	if err != nil {
		a.fail(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no") // nginx ingress: do not buffer the stream
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	send := func(event string, body any) bool {
		data, _ := json.Marshal(body)
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
			return false
		}
		return controller.Flush() == nil
	}
	if !send("ready", map[string]any{}) {
		return
	}

	ticker := time.NewTicker(tailBatchEvery)
	defer ticker.Stop()
	lastSent := time.Now()
	batch := []messageItem{}
	skipped := 0
	for {
		select {
		case record, ok := <-records:
			if !ok {
				if err := wait(); err != nil {
					send("error", map[string]string{"error": err.Error()})
				}
				return
			}
			if filter != nil && !filter.Match(record) {
				continue
			}
			if len(batch) < tailBatchLimit {
				batch = append(batch, toMessageItem(record))
			} else {
				skipped++
			}
		case <-ticker.C:
			if len(batch) > 0 || skipped > 0 {
				if !send("messages", map[string]any{"items": batch, "skipped": skipped}) {
					return
				}
				batch, skipped, lastSent = []messageItem{}, 0, time.Now()
			} else if time.Since(lastSent) > tailKeepAlive {
				if _, err := fmt.Fprint(w, ": keep-alive\n\n"); err != nil || controller.Flush() != nil {
					return
				}
				lastSent = time.Now()
			}
		case <-r.Context().Done():
			return
		}
	}
}
