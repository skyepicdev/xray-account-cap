package inbound

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"golang.org/x/time/rate"
)

var policySocket = os.Getenv("XRAY_ACCOUNT_CAP_SOCKET")
var policies sync.Map

type capPolicy struct {
	User     string    `json:"user"`
	Revision uint64    `json:"revision"`
	Upload   int       `json:"uploadMbps"`
	Download int       `json:"downloadMbps"`
	Expires  time.Time `json:"expiresAt"`
}

type policyState struct {
	mu               sync.Mutex
	policy           capPolicy
	cap              *accountCap
	uncappedSessions int
	changed          chan struct{}
}

func enterAccountCap(user string) (bool, func()) {
	if automatic != nil {
		if !validUser(user) {
			automatic.bypassed.Add(1)
			return false, func() {}
		}
		return true, func() {}
	}
	if policySocket == "" || !validUser(user) {
		return false, func() {}
	}
	value, _ := policies.LoadOrStore(user, &policyState{})
	state := value.(*policyState)
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.cap != nil && time.Now().Before(state.policy.Expires) {
		return true, func() {}
	}
	state.uncappedSessions++
	return false, func() {
		state.mu.Lock()
		state.uncappedSessions--
		state.mu.Unlock()
	}
}

func init() {
	if policySocket == "" {
		return
	}
	dir, err := os.Stat(filepath.Dir(policySocket))
	if err != nil || !dir.IsDir() || dir.Mode().Perm() != 0700 {
		panic("XRAY_ACCOUNT_CAP_SOCKET requires a private 0700 directory")
	}
	loadPolicies()
	if raw := os.Getenv("XRAY_FAIR_SHARE_MBPS"); raw != "" {
		mbps, err := strconv.Atoi(raw)
		if err != nil || mbps < 1 || mbps > 10000 {
			panic("invalid XRAY_FAIR_SHARE_MBPS")
		}
		if fairStatus()["activePolicies"] == 0 {
			automatic = newFairScheduler(mbps)
		}
	}
	listener, err := net.Listen("unix", policySocket)
	if err != nil {
		panic(err)
	}
	if err := os.Chmod(policySocket, 0600); err != nil {
		listener.Close()
		panic(err)
	}
	server := http.Server{ReadHeaderTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, Handler: http.HandlerFunc(serveCap)}
	go server.Serve(listener)
}

func loadPolicies() {
	entries, err := os.ReadDir(filepath.Dir(policySocket))
	if err != nil {
		panic(err)
	}
	for _, entry := range entries {
		user, ok := strings.CutSuffix(entry.Name(), ".policy.json")
		if !ok {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(policySocket), entry.Name()))
		var saved capPolicy
		if err != nil || json.Unmarshal(raw, &saved) != nil || saved.User != user || !validPolicy(saved) {
			panic("invalid saved account-cap policy")
		}
		state := &policyState{}
		state.replace(saved)
		policies.Store(user, state)
	}
}

func (s *policyState) replace(next capPolicy) {
	if s.changed != nil {
		close(s.changed)
	}
	s.changed = make(chan struct{})
	s.policy = next
	s.cap = nil
	if next.Upload != 0 && time.Now().Before(next.Expires) {
		s.cap = &accountCap{up: makeBucket(next.Upload), down: makeBucket(next.Download)}
	}
}

func savePolicy(next capPolicy) error {
	if policySocket == "" || policySocket == "test-only" {
		return nil
	}
	dir := filepath.Dir(policySocket)
	file, err := os.CreateTemp(dir, ".policy-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(next)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(file.Name(), filepath.Join(dir, next.User+".policy.json"))
}

func serveCap(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/account-cap" {
		http.NotFound(w, r)
		return
	}
	if r.Method == http.MethodGet && r.URL.Query().Get("user") == "" {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"version": 1, "protocol": "vless", "fairShare": fairStatus()})
		return
	}
	if r.Method == http.MethodGet {
		value, ok := policies.Load(r.URL.Query().Get("user"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		state := value.(*policyState)
		state.mu.Lock()
		defer state.mu.Unlock()
		writeCapState(w, state)
		return
	}
	if r.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var next capPolicy
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&next); err != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid policy", http.StatusBadRequest)
		return
	}
	next.Expires = next.Expires.UTC()
	if !validPolicy(next) {
		http.Error(w, "invalid policy", http.StatusBadRequest)
		return
	}
	if automatic != nil && next.Upload != 0 {
		http.Error(w, "automatic scheduling enabled", http.StatusConflict)
		return
	}
	value, _ := policies.LoadOrStore(next.User, &policyState{})
	state := value.(*policyState)
	state.mu.Lock()
	defer state.mu.Unlock()
	if next.Revision < state.policy.Revision || (next.Revision == state.policy.Revision && next != state.policy) {
		http.Error(w, "stale or conflicting revision", http.StatusConflict)
		return
	}
	if next.Revision > state.policy.Revision {
		if err := savePolicy(next); err != nil {
			http.Error(w, "could not save policy", http.StatusServiceUnavailable)
			return
		}
		state.replace(next)
	}
	writeCapState(w, state)
}

func validUser(user string) bool {
	id, err := strconv.ParseUint(user, 10, 63)
	return err == nil && id > 0 && strconv.FormatUint(id, 10) == user
}

func validPolicy(p capPolicy) bool {
	return validUser(p.User) && p.Revision > 0 &&
		p.Upload >= 0 && p.Upload <= 10000 && p.Download >= 0 && p.Download <= 10000 &&
		(p.Upload == 0) == (p.Download == 0) && (p.Upload == 0 || !p.Expires.IsZero())
}

func writeCapState(w http.ResponseWriter, state *policyState) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"revision": state.policy.Revision, "active": state.cap != nil && time.Now().Before(state.policy.Expires), "uncappedSessions": state.uncappedSessions})
}

func currentBucket(user string, upload bool) (*rate.Limiter, time.Time, <-chan struct{}) {
	if value, ok := policies.Load(user); ok {
		state := value.(*policyState)
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.policy.Revision != 0 {
			if state.cap == nil || !time.Now().Before(state.policy.Expires) {
				return nil, time.Time{}, nil
			}
			if upload {
				return state.cap.up, state.policy.Expires, state.changed
			}
			return state.cap.down, state.policy.Expires, state.changed
		}
	}
	return nil, time.Time{}, nil
}

type accountCap struct {
	up, down *rate.Limiter
}

func makeBucket(mbps int) *rate.Limiter {
	bytesPerSecond := mbps * 125000
	return rate.NewLimiter(rate.Limit(bytesPerSecond), max(64*1024, bytesPerSecond/20))
}

// Preserve buffer and packet boundaries; reserve tokens in bounded chunks.
func waitForBytes(ctx context.Context, user string, upload bool, length int) error {
	if automatic != nil {
		return automatic.wait(ctx, user, upload, length)
	}
	for length > 0 {
		bucket, expiry, changed := currentBucket(user, upload)
		if bucket == nil {
			return nil
		}
		size := min(length, bucket.Burst())
		now := time.Now()
		reservation := bucket.ReserveN(now, size)
		delay := reservation.DelayFrom(now)
		expiring := !expiry.IsZero() && now.Add(delay).After(expiry)
		if expiring {
			reservation.CancelAt(now)
			delay = max(0, time.Until(expiry))
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			reservation.Cancel()
			return ctx.Err()
		case <-changed:
			timer.Stop()
			reservation.Cancel()
		case <-timer.C:
			if !expiring {
				length -= size
			}
		}
	}
	return nil
}

type cappedReader struct {
	buf.Reader
	ctx  context.Context
	user string
}

func (r cappedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.Reader.ReadMultiBuffer()
	if capErr := waitForBytes(r.ctx, r.user, true, int(mb.Len())); capErr != nil {
		buf.ReleaseMulti(mb)
		return nil, capErr
	}
	return mb, err
}

type cappedWriter struct {
	buf.Writer
	ctx     context.Context
	user    string
	padding *bool
	batch   int
}

func (w cappedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	// Deliver each completed grant before requesting more. Only byte streams
	// past Vision framing can be split. Writers own only the supplied prefix.
	if w.batch > 0 && !*w.padding {
		for len(mb) > 0 {
			if int(mb[0].Len()) > w.batch {
				// SplitSize copies a partial first buffer into a standard buf.Size buffer.
				rest, prefix := buf.SplitSize(mb, int32(min(w.batch, buf.Size)))
				if err := w.writeGrant(prefix); err != nil {
					buf.ReleaseMulti(rest)
					return err
				}
				mb = rest
				continue
			}
			n, size := 1, int(mb[0].Len())
			for n < len(mb) && size+int(mb[n].Len()) <= w.batch {
				size += int(mb[n].Len())
				n++
			}
			if n == len(mb) {
				break
			}
			if err := w.writeGrant(mb[:n:n]); err != nil {
				buf.ReleaseMulti(mb[n:])
				return err
			}
			mb = mb[n:]
		}
	}
	return w.writeGrant(mb)
}

func (w cappedWriter) writeGrant(mb buf.MultiBuffer) error {
	if err := waitForBytes(w.ctx, w.user, false, int(mb.Len())); err != nil {
		buf.ReleaseMulti(mb)
		return err
	}
	return w.Writer.WriteMultiBuffer(mb)
}
