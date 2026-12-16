package inbound

import (
	"context"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFairShareImmediateGrant(t *testing.T) {
	s := newFairScheduler(1000)
	s.last = time.Now().Add(-time.Second)
	if err := s.wait(t.Context(), "1", false, 32000); err != nil {
		t.Fatal(err)
	}
	if s.tokens != 1250000-32000 || s.bytes != 32000 || s.recent["1"].service != 32000 || s.timer != nil {
		t.Fatal("immediate grant did not debit the shared budget exactly once")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if s.wait(ctx, "1", true, 32000) != context.Canceled || s.bytes != 32000 {
		t.Fatal("canceled grant consumed budget")
	}
}

func TestFairShareIsolation(t *testing.T) {
	s := newFairScheduler(32)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var totals [3]atomic.Int64
	var wg sync.WaitGroup
	start := func(id, flows int) {
		for i := 0; i < flows; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				user := strconv.Itoa(id + 1)
				for s.wait(ctx, user, i%2 == 0, 4000) == nil {
					totals[id].Add(4000)
				}
			}()
		}
	}
	start(0, 100)
	start(1, 1)
	start(2, 1)
	time.Sleep(2 * time.Second)
	cancel()
	wg.Wait()
	total := totals[0].Load() + totals[1].Load() + totals[2].Load()
	for i := range totals {
		fraction := float64(totals[i].Load()) / float64(total)
		if total == 0 || fraction < 0.30 || fraction > 0.367 {
			t.Errorf("account %d: %f of %d", i, fraction, total)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queued != 0 || len(s.accounts) != 0 || s.ring.Len() != 0 || len(s.slots) != 0 {
		t.Fatal("cancellation leaked reservations")
	}
}

func TestFairShareIdleAndSmall(t *testing.T) {
	s := newFairScheduler(8)
	for id := 1; id <= 99; id++ {
		if err := s.wait(t.Context(), strconv.Itoa(id), false, 0); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.wait(ctx, "1", false, 1000000) }()
	for i := 0; i < 10; i++ {
		for _, user := range []string{"2", "3"} {
			if err := s.wait(ctx, user, true, 1000); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestFairShareControl(t *testing.T) {
	automatic = newFairScheduler(10)
	defer func() { automatic = nil }()
	if ok, _ := enterAccountCap("123"); !ok {
		t.Fatal("automatic session bypass")
	}
	if ok, _ := enterAccountCap(""); ok || automatic.bypassed.Load() != 1 {
		t.Fatal("unidentified session not reported")
	}
	body := `{"user":"123","revision":1,"uploadMbps":3,"downloadMbps":3,"expiresAt":"2099-01-01T00:00:00Z"}`
	res := httptest.NewRecorder()
	serveCap(res, httptest.NewRequest("PUT", "/v1/account-cap", strings.NewReader(body)))
	if res.Code != 409 {
		t.Fatal(res.Code)
	}
}
