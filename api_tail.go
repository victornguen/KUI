package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/victornguen/KUI/internal/kafka"
)

const (
	tailBatchEvery = 500 * time.Millisecond
	// tailBatchLimit caps messages per batch; the rest are counted as skipped,
	// so a busy topic cannot flood the browser.
	tailBatchLimit = 200
	tailKeepAlive  = 15 * time.Second
	// tailMaxAge ends a stream so its slot frees up and the session is checked
	// again: EventSource reconnects by itself and logs in afresh.
	tailMaxAge = 30 * time.Minute
	// tailsPerUser caps one signed-in user's share of maxTails.
	tailsPerUser = 4
)

// tailSlots counts open tails per signed-in user.
type tailSlots struct {
	mu    sync.Mutex
	users map[string]int
}

func (s *tailSlots) take(user string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.users == nil {
		s.users = map[string]int{}
	}
	if s.users[user] >= tailsPerUser {
		return false
	}
	s.users[user]++
	return true
}

func (s *tailSlots) release(user string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.users[user]--; s.users[user] <= 0 {
		delete(s.users, user)
	}
}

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
	user, signedIn := a.auth.session(r)
	if signedIn {
		if !a.tailSlots.take(user.Email) {
			writeError(w, http.StatusTooManyRequests, fmt.Sprintf("you have %d live tails open; close one and retry", tailsPerUser))
			return
		}
		defer a.tailSlots.release(user.Email)
	}
	select {
	case a.tails <- struct{}{}:
		defer func() { <-a.tails }()
	default:
		writeError(w, http.StatusTooManyRequests, "too many live tails are open; close one and retry")
		return
	}
	deadline := time.Now().Add(tailMaxAge)
	if signedIn && time.Unix(user.Expires, 0).Before(deadline) {
		deadline = time.Unix(user.Expires, 0)
	}
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	records, wait, err := a.clusters.Tail(ctx, r.PathValue("cluster"), r.PathValue("topic"), partition)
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
		case <-ctx.Done():
			return
		}
	}
}
