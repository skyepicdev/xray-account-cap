package scenarios

import (
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Use one local client process for additional accounts. Each listener routes
// to its own VLESS credential. All clients use the same source IP.
func (b *realityBench) extraAccounts(server, client, firstID string, count int) (string, string) {
	var cfg struct {
		Inbounds, Outbounds []json.RawMessage
	}
	if err := json.Unmarshal([]byte(client), &cfg); err != nil {
		b.t.Fatal(err)
	}
	var listener struct{ Settings json.RawMessage }
	if err := json.Unmarshal(cfg.Inbounds[0], &listener); err != nil {
		b.t.Fatal(err)
	}
	var credentials, inbounds, outbounds, rules []string
	for i := 2; i < count; i++ {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			b.t.Fatal(err)
		}
		defer l.Close()
		port := l.Addr().(*net.TCPAddr).Port
		b.ports = append(b.ports, fmt.Sprint(port))
		tag := fmt.Sprintf("client-%d", i)
		id := fmt.Sprintf("8da02a8b-06a0-4b1a-8068-%012x", i)
		credentials = append(credentials, fmt.Sprintf(`{"id":%q,"email":"%d","flow":"xtls-rprx-vision"}`, id, i+101))
		inbounds = append(inbounds, fmt.Sprintf(`{"tag":%q,"listen":"127.0.0.1","port":%d,"protocol":"dokodemo-door","settings":%s}`, tag, port, listener.Settings))
		outbounds = append(outbounds, fmt.Sprintf(`{"tag":%q,%s`, tag, strings.Replace(string(cfg.Outbounds[0])[1:], firstID, id, 1)))
		rules = append(rules, fmt.Sprintf(`{"type":"field","inboundTag":[%q],"outboundTag":%q}`, tag, tag))
	}
	return strings.Replace(server, `"clients":[`, `"clients":[`+strings.Join(credentials, ",")+`,`, 1),
		fmt.Sprintf(`{"inbounds":[%s,%s],"outbounds":[%s,%s],"routing":{"rules":[%s]}}`, cfg.Inbounds[0], strings.Join(inbounds, ","), cfg.Outbounds[0], strings.Join(outbounds, ","), strings.Join(rules, ","))
}

func TestAccountCompetition(t *testing.T) {
	if os.Getenv("XRAY_BENCH_COMPETITION") != "1" {
		t.Skip("opt-in extended Vision competition scenarios")
	}
	const budget = 100
	runAccountReality(t, budget, 100, 8, func(b *realityBench) {
		b.checkAutomatic()
		var counts [3]atomic.Int64
		check := func(label string, duration time.Duration, targets ...float64) {
			t.Helper()
			var initial [3]int64
			for i := range targets {
				initial[i] = counts[i].Load()
			}
			start := time.Now()
			time.Sleep(duration)
			seconds := time.Since(start).Seconds()
			sum := 0.0
			for i, target := range targets {
				rate := float64(counts[i].Load()-initial[i]) / 125000 / seconds
				sum += rate
				t.Logf("%s %.3fs account=%d Mbps=%.3f target=%.3f", label, seconds, i+101, rate, target)
				if math.Abs(rate-target) > .1*target {
					t.Errorf("%s account %d outside ±10%%", label, i+101)
				}
			}
			if sum < .95*budget || sum > 1.05*budget {
				t.Errorf("%s budget utilization %.3f%%", label, sum)
			}
		}
		var idle []net.Conn
		for i := 1; i < 100; i++ {
			idle = append(idle, b.dial(i, 'I'))
		}
		stopA := b.stream(0, 'D', &counts[0])
		time.Sleep(time.Second)
		check("99 idle", 30*time.Second, 100)
		for _, c := range idle {
			c.Close()
		}
		stopB := b.stream(1, '5', &counts[1])
		stopC := b.stream(2, 'T', &counts[2])
		check("light", 30*time.Second, 85, 5, 10)
		stopB()
		stopC()
		stopB = b.stream(1, 'D', &counts[1])
		stopC = b.stream(2, 'D', &counts[2])
		time.Sleep(time.Second)
		check("redistribute", time.Second, 100./3, 100./3, 100./3)
		check("saturated", 30*time.Second, 100./3, 100./3, 100./3)
		stopB()
		stopC()
		time.Sleep(time.Second)
		check("recover", time.Second, 100)
		var extra []func()
		for range 99 {
			extra = append(extra, b.stream(0, 'D', &counts[0]))
		}
		stopB = b.stream(1, 'D', &counts[1])
		time.Sleep(2 * time.Second)
		check("100 vs 1", 30*time.Second, 50, 50)
		stopA()
		stopB()
		for _, stop := range extra {
			stop()
		}
		b.checkAutomatic()
	})
}
