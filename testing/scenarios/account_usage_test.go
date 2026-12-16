package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	statscmd "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/testing/servers/tcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// No backend is started. Disconnect the control client during each transfer
// and check Xray's actual per-user counters, not the scheduler's grant count.
func TestAccountUsage(t *testing.T) {
	addr := fmt.Sprintf("127.0.0.1:%d", tcp.PickPort())
	runAccountFixture(t, 16, 2, 8, addr, func(b *realityBench) {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		stats := statscmd.NewStatsServiceClient(conn)
		read := func(id int) [2]int64 {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var values [2]int64
			for i, direction := range []string{"uplink", "downlink"} {
				name := fmt.Sprintf("user>>>%d>>>traffic>>>%s", id, direction)
				res, err := stats.GetStats(ctx, &statscmd.GetStatsRequest{Name: name})
				if err != nil {
					t.Fatal(err)
				}
				values[i] = res.GetStat().GetValue()
			}
			return values
		}
		transfer := func(account int) {
			t.Helper()
			b.control.CloseIdleConnections()
			c := b.dial(account, 'E')
			defer c.Close()
			data := bytes.Repeat([]byte{byte(account + 1)}, 1<<20)
			start := time.Now()
			if _, err := c.Write(data); err != nil {
				t.Fatal(err)
			}
			reply := make([]byte, len(data))
			if _, err := io.ReadFull(c, reply); err != nil || !bytes.Equal(data, reply) {
				t.Fatalf("echo mismatch: %v", err)
			}
			if time.Since(start) < 950*time.Millisecond {
				t.Fatal("automatic budget bypassed without control client")
			}
		}
		b.checkAutomatic()
		transfer(0)
		first := read(101)
		b.checkAutomatic()
		transfer(1)
		second := read(102)
		b.checkAutomatic()
		if first != read(101) || second != read(102) {
			t.Fatal("cross-account traffic or capability read changed counters")
		}
		for _, values := range [][2]int64{first, second} {
			t.Logf("1 MiB echo including inner TLS: %v", values)
			for _, n := range values {
				if n < 1<<20 || n > (1<<20)+(32<<10) {
					t.Fatalf("missing or duplicate usage: %d", n)
				}
			}
		}
	})
}
