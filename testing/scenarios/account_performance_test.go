package scenarios

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type realityBench struct {
	t           *testing.T
	offered     atomic.Int64
	budget, pid int
	serverPort  int
	control     *http.Client
	ports       []string
	up, down    atomic.Int64
}

// Pace each endpoint independently. Use elapsed time rather than counting
// ticker events so scheduler jitter does not silently reduce the offered load.
func (b *realityBench) send(c net.Conn) error {
	offered := b.offered.Load()
	if offered == 0 {
		_, err := io.Copy(c, zeroReader{})
		return err
	}
	start := time.Now()
	payload := make([]byte, 32768)
	for sent := int64(0); ; {
		due := start.Add(time.Duration(float64(sent) * 1e9 / (float64(offered) * 62500)))
		if delay := time.Until(due); delay > 0 {
			time.Sleep(delay)
		}
		n, err := c.Write(payload)
		if err != nil {
			return err
		}
		sent += int64(n)
	}
}

func (b *realityBench) serve(c net.Conn, op byte) {
	c.SetDeadline(time.Now().Add(5 * time.Minute))
	switch op {
	case 'P':
		c.Write([]byte{1})
	case 'E':
		io.CopyN(c, c, 1<<20)
	case 'D':
		b.send(c)
	case 'U':
		countReads(c, &b.up)
	case 'I':
		io.Copy(io.Discard, c)
	case '5', 'T':
		n := 6250
		if op == 'T' {
			n *= 2
		}
		payload := make([]byte, n)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for range tick.C {
			if _, err := c.Write(payload); err != nil {
				return
			}
		}
	}
}

func countReads(c net.Conn, counter *atomic.Int64) error {
	buf := make([]byte, 32768)
	for {
		n, err := c.Read(buf)
		counter.Add(int64(n))
		if err != nil {
			return err
		}
	}
}

func (b *realityBench) dial(account int, op byte) net.Conn {
	b.t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", "127.0.0.1:"+b.ports[account], &tls.Config{
		InsecureSkipVerify: true, ServerName: "pilot.example", MinVersion: tls.VersionTLS13,
	})
	if err != nil {
		b.t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte{op}); err != nil {
		c.Close()
		b.t.Fatal(err)
	}
	return c
}

func (b *realityBench) stream(account int, op byte, counter *atomic.Int64) func() {
	c := b.dial(account, op)
	c.SetDeadline(time.Now().Add(5 * time.Minute))
	done := make(chan error, 1)
	go func() {
		if op != 'U' {
			done <- countReads(c, counter)
			return
		}
		done <- b.send(c)
	}()
	b.t.Cleanup(func() { c.Close() })
	return func() {
		select {
		case err := <-done:
			b.t.Fatalf("stream ended early: %v", err)
		default:
			c.Close()
			<-done
		}
	}
}

type procSample struct {
	at                          time.Time
	cpu, rss, retrans, up, down int64
}

// Linux procfs: USER_HZ=100 on the amd64 Docker test host. TCP counters
// cover the whole isolated network namespace, including the TLS endpoints.
func (b *realityBench) sample() procSample {
	read := func(path string) []string {
		data, err := os.ReadFile(path)
		if err != nil {
			b.t.Fatal(err)
		}
		return strings.Fields(string(data))
	}
	num := func(s string) int64 {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			b.t.Fatal(err)
		}
		return n
	}
	stat := read(fmt.Sprintf("/proc/%d/stat", b.pid))
	snmp := read("/proc/net/snmp")
	i := slices.Index(snmp, "Tcp:")
	if i < 0 {
		b.t.Fatal("no TCP counters")
	}
	tcp := snmp[i+1:]
	width := slices.Index(tcp, "Tcp:")
	idx := slices.Index(tcp, "RetransSegs")
	if idx < 0 || width <= idx {
		b.t.Fatal("missing RetransSegs")
	}
	return procSample{time.Now(), num(stat[13]) + num(stat[14]), num(stat[23]) * int64(os.Getpagesize()), num(tcp[width+1+idx]), b.up.Load(), b.down.Load()}
}

func (b *realityBench) measure(run int) {
	stopUp := b.stream(0, 'U', nil)
	stopDown := b.stream(0, 'D', &b.down)
	time.Sleep(2 * time.Second)
	start := b.sample()
	peak := start.rss
	var delays []time.Duration
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for time.Since(start.at) < 60*time.Second {
		<-tick.C
		before := time.Now()
		c := b.dial(1, 'P')
		var reply [1]byte
		_, err := io.ReadFull(c, reply[:])
		delays = append(delays, time.Since(before))
		c.Close()
		if err != nil || reply[0] != 1 {
			b.t.Fatalf("probe: %v %v", reply, err)
		}
		peak = max(peak, b.sample().rss)
	}
	end := b.sample()
	stopUp()
	stopDown()
	slices.Sort(delays)
	sec := end.at.Sub(start.at).Seconds()
	up, down := float64(end.up-start.up)/125000/sec, float64(end.down-start.down)/125000/sec
	b.t.Logf("run=%d budget=%d sec=%.3f up=%.3f down=%.3f sumMbps=%.3f cpuPct=%.3f peakRSSMiB=%.3f retrans=%d probes=%d p95ms=%.3f", run, b.budget, sec, up, down, up+down, float64(end.cpu-start.cpu)/sec, float64(peak)/(1<<20), end.retrans-start.retrans, len(delays), float64(delays[(95*len(delays)-1)/100])/1e6)
	if up == 0 || down == 0 {
		b.t.Fatal("no useful load")
	}
	if offered := b.offered.Load(); offered > 0 {
		for _, rate := range []float64{up, down} {
			if rate < .49*float64(offered) || rate > .51*float64(offered) {
				b.t.Errorf("run %d: unmatched direction %.3f Mbps, total offered %d", run, rate, offered)
			}
		}
	} else if b.budget > 0 && (up+down < .95*float64(b.budget) || up+down > 1.05*float64(b.budget)) {
		b.t.Errorf("run %d: delivered %.3f Mbps outside ±5%% of %d Mbps", run, up+down, b.budget)
	}
}

// XRAY_BENCH_MBPS=0 for baseline, positive for automatic. Set
// XRAY_BENCH_BINARY to an absolute path for prebuilt Xray. Run sequentially
// in separate --network none Linux amd64 containers with /src mounted read
// only, the same Go module/build caches, and the baseline image's Xray copied
// to /baseline/xray. From /src in golang:1.27:
//
//	XRAY_BENCH_BINARY=/baseline/xray XRAY_BENCH_MBPS=0 go test -count=1 -v -run '^TestAccountPerformance$' ./testing/scenarios
//	go build -o /tmp/xray ./main
//	XRAY_BENCH_BINARY=/tmp/xray XRAY_BENCH_MBPS=1000 go test -count=1 -v -run '^TestAccountPerformance$' ./testing/scenarios
//	XRAY_BENCH_BINARY=/tmp/xray XRAY_BENCH_COMPETITION=1 go test -count=1 -v -run '^TestAccount(Competition|XUDPCompetition|FairReality)$' ./testing/scenarios
//
// A pass only checks offered traffic, probe success and (for automatic)
// utilization. Compare CPU only at matched delivered rates. A loopback
// budget is not evidence of sustainable capacity on a physical link.
func TestAccountPerformance(t *testing.T) {
	raw := os.Getenv("XRAY_BENCH_MBPS")
	if raw == "" {
		t.Skip("opt-in Linux performance test")
	}
	budget, err := strconv.Atoi(raw)
	if err != nil || budget < 0 {
		t.Fatal("bad budget")
	}
	offered := 0
	if raw := os.Getenv("XRAY_BENCH_OFFERED_MBPS"); raw != "" {
		offered, err = strconv.Atoi(raw)
		if err != nil || offered < 1 || offered > 10000 || (budget > 0 && offered > budget) {
			t.Fatal("bad offered load")
		}
	}
	runAccountReality(t, budget, 2, 8, func(b *realityBench) {
		b.offered.Store(int64(offered))
		if budget > 0 {
			b.checkAutomatic()
		}
		for i := 1; i <= 3; i++ {
			b.measure(i)
		}
		if budget > 0 {
			b.checkAutomatic()
		}
	})
}

// Restart all fixture processes for each measurement, alternating the order
// within pairs to avoid always giving one binary a colder machine.
func TestAccountMatchedPerformance(t *testing.T) {
	baseline, candidate := os.Getenv("XRAY_BENCH_BASELINE"), os.Getenv("XRAY_BENCH_BINARY")
	if baseline == "" {
		t.Skip("opt-in matched Linux performance test")
	}
	if candidate == "" || baseline == candidate {
		t.Fatal("require distinct baseline and candidate binaries")
	}
	t.Setenv("XRAY_BENCH_OFFERED_MBPS", "800")
	for i := 1; i <= 4; i++ {
		for _, mode := range []bool{i%2 == 0, i%2 != 0} {
			budget, binary := 0, baseline
			if mode {
				budget, binary = 1000, candidate
			}
			t.Run(fmt.Sprintf("pair%d-budget%d", i, budget), func(t *testing.T) {
				t.Setenv("XRAY_BENCH_BINARY", binary)
				runAccountReality(t, budget, 2, 8, func(b *realityBench) {
					b.offered.Store(800)
					if mode {
						b.checkAutomatic()
					}
					b.measure(i)
				})
			})
		}
	}
}

func (b *realityBench) checkAutomatic() {
	b.t.Helper()
	resp, err := b.control.Get("http://local/v1/account-cap")
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	var caps struct{ FairShare map[string]any }
	if err := json.NewDecoder(resp.Body).Decode(&caps); err != nil {
		b.t.Fatal(err)
	}
	s := caps.FairShare
	if resp.StatusCode != 200 || s["mode"] != "automatic" || s["budgetMbps"] != float64(b.budget) || s["bypassed"] != float64(0) || s["activePolicies"] != float64(0) {
		b.t.Fatalf("unexpected fairShare: %v", s)
	}
	for _, name := range []string{"throughputMbps", "competingAccounts", "queueDelayMs"} {
		if n, ok := s[name].(float64); !ok || n < 0 {
			b.t.Fatalf("bad %s: %v", name, s)
		}
	}
	if _, err := time.Parse(time.RFC3339Nano, fmt.Sprint(s["sampledAt"])); err != nil {
		b.t.Fatal(err)
	}
	b.t.Logf("fairShare: %v", s)
}

func (b *realityBench) xudp() {
	c, err := net.Dial("udp", "127.0.0.1:"+b.ports[0])
	if err != nil {
		b.t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	packet := make([]byte, 1200)
	reply := make([]byte, 1500)
	start := time.Now()
	for i := range 256 {
		packet[0] = byte(i)
		if _, err := c.Write(packet); err != nil {
			b.t.Fatal(err)
		}
		n, err := c.Read(reply)
		if err != nil || !bytes.Equal(reply[:n], packet) {
			b.t.Fatalf("XUDP echo %d: n=%d err=%v", i, n, err)
		}
	}
	elapsed := time.Since(start)
	want := time.Second * 2 * 256 * 1200 / time.Duration(b.budget*125000)
	b.t.Logf("XUDP 256 echoes: elapsed=%v payload floor=%v", elapsed, want)
	if elapsed < want*9/10 {
		b.t.Fatal("XUDP exceeded shared bidirectional budget")
	}
}

func TestAccountFairReality(t *testing.T) {
	runAccountReality(t, 8, 2, 8, func(b *realityBench) {
		b.checkAutomatic()
		b.xudp()
		var a, c atomic.Int64
		stopA := b.stream(0, 'D', &a)
		stopA2 := b.stream(0, 'D', &a)
		stopB := b.stream(1, 'D', &c)
		time.Sleep(500 * time.Millisecond)
		start := time.Now()
		x, y := a.Load(), c.Load()
		time.Sleep(3 * time.Second)
		x, y = a.Load()-x, c.Load()-y
		rate := float64(x+y) / 125000 / time.Since(start).Seconds()
		share := float64(x) / float64(x+y)
		b.checkAutomatic()
		stopA()
		stopA2()
		stopB()
		t.Logf("Vision A(2) vs B(1): %.3f Mbps, A share %.3f", rate, share)
		if rate < 6.4 || rate > 8.4 || share < .4 || share > .6 {
			t.Fatal("unexpected Vision budget or account share")
		}
	})
}
