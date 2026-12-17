package scenarios

import (
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// Keep the single A connection open throughout the competition and recovery.
// Both modes use the same source pacing and the same TLS/Vision path.
func TestAccountStability(t *testing.T) {
	if os.Getenv("XRAY_BENCH_STABILITY") != "1" {
		t.Skip("opt-in sustained OFF/ON comparison")
	}
	for _, budget := range []int{0, 20} {
		t.Run(fmt.Sprintf("budget-%d", budget), func(t *testing.T) {
			runAccountReality(t, budget, 3, 8, func(b *realityBench) {
				b.offered.Store(64) // send() divides the offered load by two
				var totals [3][10]atomic.Int64
				var streams [3][]func()
				for _, phase := range []struct {
					name     string
					count    [3]int
					duration time.Duration
				}{
					{"solo", [3]int{1}, 15 * time.Second},
					{"equal", [3]int{1, 1, 1}, 60 * time.Second},
					{"A10", [3]int{10, 1, 1}, 60 * time.Second},
					{"B10", [3]int{1, 10, 1}, 60 * time.Second},
					{"recovery", [3]int{1}, 60 * time.Second},
				} {
					for i, n := range phase.count {
						for len(streams[i]) > n {
							j := len(streams[i]) - 1
							streams[i][j]()
							streams[i] = streams[i][:j]
						}
					}
					for i, n := range phase.count {
						for len(streams[i]) < n {
							streams[i] = append(streams[i], b.stream(i, 'D', &totals[i][len(streams[i])]))
						}
					}
					time.Sleep(time.Second)
					start := b.sample()
					var initial, previous [3]int64
					var last [3][10]time.Duration
					var seen [3][10]int64
					var gaps [3]time.Duration
					for i := range totals {
						for j := range streams[i] {
							seen[i][j] = totals[i][j].Load()
							initial[i] += seen[i][j]
						}
					}
					previous = initial
					var recovery float64
					for time.Since(start.at) < phase.duration {
						time.Sleep(10 * time.Millisecond)
						elapsed := time.Since(start.at)
						for i, n := range phase.count {
							if n == 0 {
								continue
							}
							previous[i] = 0
							for j := 0; j < n; j++ {
								v := totals[i][j].Load()
								previous[i] += v
								gap := elapsed - last[i][j]
								gaps[i] = max(gaps[i], gap)
								if gap >= 12*time.Second {
									t.Fatalf("%s account %d stream %d stalled", phase.name, i, j)
								}
								if v != seen[i][j] {
									seen[i][j], last[i][j] = v, elapsed
								}
							}
						}
						if recovery == 0 && elapsed >= time.Second {
							recovery = float64(previous[0]-initial[0]) / 125000 / elapsed.Seconds()
						}
					}
					end := b.sample()
					var sum float64
					for i, n := range phase.count {
						if n == 0 {
							continue
						}
						rate := float64(previous[i]-initial[i]) / 125000 / end.at.Sub(start.at).Seconds()
						sum += rate
						target := float64(32 * n)
						if budget > 0 {
							target = 20
							if phase.count[1] > 0 {
								target /= 3
							}
						}
						t.Logf("%s account %d: %.3f Mbps, longest stream gap %v", phase.name, i, rate, gaps[i])
						if math.Abs(rate-target) > .10*target {
							t.Errorf("%s account %d outside target", phase.name, i)
						}
					}
					t.Logf("%s total %.3f Mbps, A second second %.3f Mbps, namespace retransmits %d", phase.name, sum, recovery, end.retrans-start.retrans)
					if budget > 0 && (sum < 19 || sum > 21 || (phase.name == "recovery" && recovery < 19)) {
						t.Errorf("%s failed budget or recovery gate", phase.name)
					}
					if budget > 0 {
						b.checkAutomatic()
					}
				}
				streams[0][0]()
			})
		})
	}
}
