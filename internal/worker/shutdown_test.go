package worker_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abdulrahman-muhammed-07/hookrelay/internal/config"
	"github.com/abdulrahman-muhammed-07/hookrelay/internal/pgtest"
	"github.com/abdulrahman-muhammed-07/hookrelay/internal/store"
	"github.com/abdulrahman-muhammed-07/hookrelay/internal/worker"
)

// TestShutdownFinishesTheInFlightAttemptAndReleasesTheRest cancels the pool
// while a receiver is still answering the first of three claimed deliveries.
// The started attempt must complete and be recorded as delivered; the two
// claims that never started must go back to pending with no attempt counted.
// Nothing may be left in "processing".
func TestShutdownFinishesTheInFlightAttemptAndReleasesTheRest(t *testing.T) {
	st := pgtest.NewStore(t)
	ctx := context.Background()

	started := make(chan struct{}, 1)
	var hits atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		started <- struct{}{}
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	for i := 0; i < 3; i++ {
		if _, err := st.CreateSubscription(ctx, receiver.URL, []string{store.MatchAll}, randomSecret(t)); err != nil {
			t.Fatalf("CreateSubscription: %v", err)
		}
	}
	if _, n, err := st.CreateEventWithDeliveries(ctx, "order.created", json.RawMessage(`{"id":1}`), 5); err != nil || n != 3 {
		t.Fatalf("CreateEventWithDeliveries = %d, err %v; want 3", n, err)
	}

	cfg := config.Config{
		Workers:          1,
		ClaimBatch:       10,
		PollInterval:     10 * time.Millisecond,
		MaxAttempts:      5,
		BackoffBase:      time.Second,
		BackoffFactor:    2,
		BackoffCap:       time.Minute,
		HTTPTimeout:      2 * time.Second,
		MaxResponseBytes: 1024,
		StaleAfter:       time.Minute,
		ReapInterval:     time.Minute,
	}
	pool := worker.New(st, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		pool.Run(runCtx)
		close(done)
	}()

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("receiver never got the first delivery")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pool did not stop after cancel")
	}

	if got := hits.Load(); got != 1 {
		t.Errorf("receiver hits = %d, want 1 (no attempt may start after cancel)", got)
	}
	assertCount(t, st, store.StatusDelivered, 1)
	assertCount(t, st, store.StatusPending, 2)
	assertCount(t, st, store.StatusProcessing, 0)

	pending, err := st.ListDeliveries(ctx, string(store.StatusPending), 10)
	if err != nil {
		t.Fatalf("ListDeliveries: %v", err)
	}
	for _, d := range pending {
		if d.Attempts != 0 {
			t.Errorf("released delivery %s has %d attempts, want 0", d.ID, d.Attempts)
		}
	}
}

func assertCount(t *testing.T, st *store.Store, status store.DeliveryStatus, want int) {
	t.Helper()
	rows, err := st.ListDeliveries(context.Background(), string(status), 100)
	if err != nil {
		t.Fatalf("ListDeliveries(%s): %v", status, err)
	}
	if len(rows) != want {
		t.Errorf("%s deliveries = %d, want %d", status, len(rows), want)
	}
}

// randomSecret returns a fresh signing secret, so no credential-like literal
// lives in the test source.
func randomSecret(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return hex.EncodeToString(b)
}
