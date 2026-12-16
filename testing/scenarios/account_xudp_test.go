package scenarios

import (
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Keep a bounded window outstanding on each UDP socket. A lost, reordered
// or truncated echo invalidates the run instead of reducing measured demand.
func (b *realityBench) udpLoad(account int, total *atomic.Int64) func() {
	c, err := net.Dial("udp4", "127.0.0.1:"+b.ports[account])
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(time.Minute))
	packet := make([]byte, 1200)
	send := func(seq uint64) error {
		binary.BigEndian.PutUint64(packet, seq)
		_, err := c.Write(packet)
		return err
	}
	// Complete tunnel setup before filling the steady-state window. Otherwise
	// the initial 19.2 KB burst can overflow the pre-handshake UDP queue.
	if err := send(^uint64(0)); err != nil {
		b.t.Fatal(err)
	}
	warm := make([]byte, 1500)
	if n, err := c.Read(warm); err != nil || n != len(packet) || binary.BigEndian.Uint64(warm) != ^uint64(0) {
		b.t.Fatalf("XUDP setup: %d bytes, %v", n, err)
	}
	// Keep each initial burst below 16 KiB while REALITY is dialing.
	const window = 8
	for seq := range uint64(window) {
		if err := send(seq); err != nil {
			b.t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		reply := make([]byte, 1500)
		for seq := uint64(0); ; seq++ {
			n, err := c.Read(reply)
			if err != nil {
				done <- err
				return
			}
			if n != len(packet) || binary.BigEndian.Uint64(reply) != seq {
				done <- fmt.Errorf("account %d: echo %d got %d bytes seq=%d", account, seq, n, binary.BigEndian.Uint64(reply))
				return
			}
			total.Add(int64(2 * n))
			if err := send(seq + window); err != nil {
				done <- err
				return
			}
		}
	}()
	return func() {
		select {
		case err := <-done:
			b.t.Errorf("XUDP stopped early: %v", err)
		default:
			c.Close()
			<-done
		}
	}
}

func (b *realityBench) checkTunnels(expected int) {
	data, err := os.ReadFile("/proc/net/tcp")
	if err != nil {
		b.t.Fatal(err)
	}
	count := 0
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 4 && fields[1] == fmt.Sprintf("0100007F:%04X", b.serverPort) && fields[3] == "01" {
			count++
		}
	}
	if count != expected {
		b.t.Fatalf("XUDP established server connections: got %d want %d", count, expected)
	}
}

func TestAccountXUDPCompetition(t *testing.T) {
	if os.Getenv("XRAY_BENCH_COMPETITION") != "1" {
		t.Skip("opt-in extended XUDP competition scenarios")
	}
	for _, concurrency := range []int{8, 1} {
		t.Run(fmt.Sprintf("concurrency-%d", concurrency), func(t *testing.T) {
			const budget = 20
			runAccountReality(t, budget, 2, concurrency, func(b *realityBench) {
				b.checkAutomatic()
				var a, other atomic.Int64
				var stops []func()
				for range 4 {
					stops = append(stops, b.udpLoad(0, &a))
				}
				stops = append(stops, b.udpLoad(1, &other))
				time.Sleep(2 * time.Second)
				expected := 2
				if concurrency == 1 {
					expected = 5
				}
				b.checkTunnels(expected)
				start := time.Now()
				x, y := a.Load(), other.Load()
				time.Sleep(30 * time.Second)
				x, y = a.Load()-x, other.Load()-y
				seconds := time.Since(start).Seconds()
				b.checkTunnels(expected)
				b.checkAutomatic()
				for _, stop := range stops {
					stop()
				}
				if x == 0 || y == 0 {
					t.Fatal("no sustained XUDP traffic; shares unverified")
				}
				rate := float64(x+y) / 125000 / seconds
				share := float64(x) / float64(x+y)
				t.Logf("XUDP tunnels=%d rate=%.3f Mbps share=%.4f", expected, rate, share)
				if rate < budget*.95 || rate > budget*1.05 || math.Abs(share-.5) > .05 {
					t.Fatal("XUDP utilization or share outside target")
				}
			})
		})
	}
}
