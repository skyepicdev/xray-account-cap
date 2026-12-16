package inbound

import (
	"container/list"
	"context"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Immutable after startup. Both directions spend the same node budget.
var automatic *fairScheduler

const (
	maxFairRequests = 8192
	maxFairBytes    = 64 << 20
)

type fairRequest struct {
	remaining int
	start     time.Time
	done      chan struct{}
}

type fairAccount struct {
	pending [2]list.List
	next    int
	credit  int
	link    *list.Element
	service int64
}

type fairScheduler struct {
	mu       sync.Mutex
	accounts map[string]*fairAccount
	ring     list.List
	slots    chan struct{}
	room     chan struct{}
	queued   int
	clock    int64
	recent   map[string]fairRefill
	timer    *time.Timer
	mbps     int
	quantum  int
	tokens   float64
	last     time.Time
	since    time.Time
	bytes    int64
	rate     float64
	delay    time.Duration
	waiters  int
	bypassed atomic.Uint64
}

// A producer may be copying the previous grant to a socket when its next
// turn comes. Carry only the short-lived deficit, never unused bandwidth.
type fairRefill struct {
	at      time.Time
	service int64
}

func newFairScheduler(mbps int) *fairScheduler {
	now := time.Now()
	return &fairScheduler{
		mbps: mbps, quantum: min(16384, max(512, mbps*125)),
		accounts: make(map[string]*fairAccount), recent: make(map[string]fairRefill), slots: make(chan struct{}, maxFairRequests),
		room: make(chan struct{}), last: now, since: now,
	}
}

func (s *fairScheduler) wait(ctx context.Context, user string, upload bool, size int) error {
	if size == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// No queued or blocked producers: debit the same budget without
	// allocating a channel, list nodes and a transient account per buffer.
	s.mu.Lock()
	if s.queued == 0 && s.waiters == 0 && s.timer == nil {
		now := time.Now()
		if tokens := s.available(now); tokens >= float64(size) {
			s.last, s.tokens = now, tokens-float64(size)
			s.bytes += int64(size)
			service := s.previousService(user, now) + int64(size)
			s.clock = max(s.clock, service)
			s.remember(user, now, service)
			s.delay = 0
			s.sample(now)
			s.mu.Unlock()
			return nil
		}
	}
	s.mu.Unlock()
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.slots }()
	direction := 0
	if upload {
		direction = 1
	}
	// Reserve permission only; the caller retains ownership of its buffer.
	// Never split or reorder an XUDP datagram.
	for size > 0 {
		n := min(size, 64<<10)
		if err := s.reserve(ctx, user, direction, n); err != nil {
			return err
		}
		size -= n
	}
	return ctx.Err()
}

func (s *fairScheduler) reserve(ctx context.Context, user string, direction, n int) error {
	s.mu.Lock()
	for s.queued+n > maxFairBytes {
		room := s.room
		s.waiters++
		s.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-room:
		}
		s.mu.Lock()
		s.waiters--
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	a := s.accounts[user]
	if a == nil {
		a = &fairAccount{service: s.previousService(user, time.Now())}
		delete(s.recent, user)
		if a.service < s.clock {
			a.link = s.ring.PushFront(user)
		} else {
			a.link = s.ring.PushBack(user)
		}
		s.accounts[user] = a
	}
	r := &fairRequest{remaining: n, start: time.Now(), done: make(chan struct{})}
	q := &a.pending[direction]
	entry := q.PushBack(r)
	s.queued += n
	if s.timer == nil {
		s.pump(r.start)
	}
	s.mu.Unlock()
	select {
	case <-r.done:
		return ctx.Err()
	case <-ctx.Done():
		s.mu.Lock()
		if r.remaining > 0 {
			s.queued -= r.remaining
			q.Remove(entry)
			s.removeEmpty(user, a)
			if s.queued == 0 {
				clear(s.recent)
			}
			s.notifyRoom()
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *fairScheduler) notifyRoom() {
	if s.waiters > 0 {
		close(s.room)
		s.room = make(chan struct{})
	}
}

func (s *fairScheduler) removeEmpty(user string, a *fairAccount) {
	if a.pending[0].Len()+a.pending[1].Len() == 0 {
		s.ring.Remove(a.link)
		delete(s.accounts, user)
	}
}

func (s *fairScheduler) previousService(user string, now time.Time) int64 {
	if prev, ok := s.recent[user]; ok && now.Sub(prev.at) < 20*time.Millisecond {
		return max(prev.service, s.clock-int64(8*s.quantum))
	}
	return s.clock
}

func (s *fairScheduler) remember(user string, now time.Time, service int64) {
	if len(s.recent) >= maxFairRequests {
		clear(s.recent)
	}
	s.recent[user] = fairRefill{now, service}
}

func (s *fairScheduler) available(now time.Time) float64 {
	bps := float64(s.mbps) * 125000
	return min(bps/100, s.tokens+now.Sub(s.last).Seconds()*bps)
}

// Called with mu held. No network I/O under the lock. Limit idle credit to
// ten milliseconds to absorb timer jitter; one timer serves the entire node.
func (s *fairScheduler) pump(now time.Time) {
	bps := float64(s.mbps) * 125000
	s.tokens = s.available(now)
	s.last = now
	for s.ring.Len() > 0 {
		user := s.ring.Front().Value.(string)
		a := s.accounts[user]
		// Check on each wake, including an unfinished quantum: a single
		// producer can refill its queue while the timer is armed.
		if next := a.link.Next(); next != nil && a.service > s.accounts[next.Value.(string)].service {
			s.ring.MoveToBack(a.link)
			continue
		}
		if a.credit == 0 {
			a.credit = max(s.quantum, int(min(int64(4*s.quantum), s.clock-a.service)))
		}
		if a.pending[a.next].Len() == 0 {
			a.next ^= 1
		}
		q := &a.pending[a.next]
		entry := q.Front()
		r := entry.Value.(*fairRequest)
		n := min(a.credit, r.remaining)
		target := float64(min(n, s.mbps*125))
		if s.tokens < target {
			delay := time.Duration(math.Ceil((target - s.tokens) * 1e9 / bps))
			s.timer = time.AfterFunc(delay, s.wake)
			break
		}
		n = min(n, int(s.tokens))
		s.tokens -= float64(n)
		s.bytes += int64(n)
		s.queued -= n
		a.credit -= n
		a.service += int64(n)
		s.clock = max(s.clock, a.service)
		r.remaining -= n
		if r.remaining == 0 {
			q.Remove(entry)
			s.delay = now.Sub(r.start)
			close(r.done)
			if s.ring.Len() > 1 {
				// Re-evaluate the deficit between datagrams instead of
				// prioritizing accounts with many simultaneous buffers.
				a.credit = 0
			}
		}
		if a.credit == 0 {
			s.ring.MoveToBack(a.link)
			a.next ^= 1
		}
		if a.pending[0].Len()+a.pending[1].Len() == 0 {
			s.remember(user, now, a.service)
			s.removeEmpty(user, a)
			if s.queued > 0 && s.tokens >= 1 {
				// Let the unblocked stream submit its next datagram before
				// distributing all of a late timer's accumulated budget.
				s.timer = time.AfterFunc(0, func() {
					runtime.Gosched()
					s.wake()
				})
				break
			}
		}
	}
	s.notifyRoom()
	s.sample(now)
}

func (s *fairScheduler) wake() {
	s.mu.Lock()
	s.timer = nil
	s.pump(time.Now())
	s.mu.Unlock()
}

func (s *fairScheduler) sample(now time.Time) {
	if dt := now.Sub(s.since); dt >= time.Second {
		s.rate = float64(s.bytes) / dt.Seconds() / 125000
		s.since, s.bytes = now, 0
	}
}

func fairStatus() map[string]any {
	active := 0
	policies.Range(func(_, value any) bool {
		p := value.(*policyState)
		p.mu.Lock()
		if p.cap != nil && time.Now().Before(p.policy.Expires) {
			active++
		}
		p.mu.Unlock()
		return true
	})
	stats := map[string]any{
		"mode": "off", "budgetMbps": 0, "throughputMbps": 0, "competingAccounts": 0,
		"queueDelayMs": 0, "bypassed": 0, "activePolicies": active, "sampledAt": time.Now().UTC(),
	}
	if s := automatic; s != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.sample(time.Now())
		stats["mode"], stats["budgetMbps"] = "automatic", s.mbps
		stats["throughputMbps"], stats["bypassed"] = s.rate, s.bypassed.Load()
		if competing := len(s.accounts); competing > 1 {
			stats["competingAccounts"] = competing
		}
		if len(s.accounts) > 0 {
			stats["queueDelayMs"] = s.delay.Milliseconds()
		}
	}
	return stats
}
