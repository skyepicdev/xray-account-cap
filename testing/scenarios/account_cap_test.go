package scenarios

import (
	"context"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xtls/xray-core/infra/conf/serial"
	"github.com/xtls/xray-core/testing/servers/tcp"
	"golang.org/x/sync/errgroup"
)

func TestAccountCapReality(t *testing.T) {
	runAccountReality(t, 0, 2, 8, nil)
}

func runAccountReality(t *testing.T, budget, accounts, xudpConcurrency int, bench func(*realityBench)) {
	runAccountFixture(t, budget, accounts, xudpConcurrency, "", bench)
}

func runAccountFixture(t *testing.T, budget, accounts, xudpConcurrency int, statsAddr string, bench func(*realityBench)) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "control.sock")
	t.Setenv("XRAY_ACCOUNT_CAP_SOCKET", socket)
	t.Setenv("XRAY_FAIR_SHARE_MBPS", "")
	if budget > 0 {
		t.Setenv("XRAY_FAIR_SHARE_MBPS", fmt.Sprint(budget))
	}
	decoyKey, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	private, public := base64.RawURLEncoding.EncodeToString(decoyKey.Bytes()), base64.RawURLEncoding.EncodeToString(decoyKey.PublicKey().Bytes())
	tlsKey, err := tls.X509KeyPair(pilotCert(t))
	if err != nil {
		t.Fatal(err)
	}
	decoy, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsKey}, NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { decoy.Close() })
	go func() {
		for {
			conn, err := decoy.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(10 * time.Second))
				if err := conn.(*tls.Conn).Handshake(); err != nil {
					fmt.Println("pilot TLS target:", err)
					return
				}
				io.Copy(io.Discard, conn)
			}()
		}
	}()

	const oneMiB = 1024 * 1024
	sustained := os.Getenv("XRAY_ACCOUNT_CAP_SUSTAINED_TEST") == "1"
	chunkFor := func(op byte) int64 {
		if !sustained {
			return 3 * oneMiB
		}
		if op == 'U' {
			return 19 * oneMiB
		}
		return 76 * oneMiB
	}
	timeout := 25 * time.Second
	if sustained {
		timeout = 95 * time.Second
	}
	endpoint, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsKey}, MinVersion: tls.VersionTLS13,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { endpoint.Close() })
	b := &realityBench{t: t, budget: budget}
	tcpAddr := endpoint.Addr().(*net.TCPAddr)
	datagrams, err := net.ListenUDP("udp", &net.UDPAddr{IP: tcpAddr.IP, Port: tcpAddr.Port})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { datagrams.Close() })
	go func() {
		payload := make([]byte, 1200)
		for {
			n, peer, err := datagrams.ReadFromUDP(payload)
			if err != nil {
				return
			}
			datagrams.WriteToUDP(payload[:n], peer)
		}
	}()
	go func() {
		for {
			conn, err := endpoint.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(timeout + 5*time.Second))
				var op [1]byte
				if _, err := io.ReadFull(conn, op[:]); err != nil {
					return
				}
				if bench != nil {
					b.serve(conn, op[0])
					return
				}
				if op[0] == 'U' {
					if _, err := io.CopyN(io.Discard, conn, chunkFor(op[0])); err == nil {
						conn.Write([]byte{1})
					}
				} else {
					io.CopyN(conn, zeroReader{}, chunkFor(op[0]))
				}
			}()
		}
	}()

	users := []string{"8da02a8b-06a0-4b1a-8068-b0cdd6056a51", "87e0cb4d-f045-4a1f-a469-d9e6d50e6a3f"}
	serverPort, aPort, bPort := tcp.PickPort(), tcp.PickPort(), tcp.PickPort()
	server := fmt.Sprintf(`{"inbounds":[{"listen":"127.0.0.1","port":%d,"protocol":"vless","settings":{"decryption":"none","clients":[{"id":%q,"email":"101","flow":"xtls-rprx-vision"},{"id":%q,"email":"102","flow":"xtls-rprx-vision"}]},"streamSettings":{"network":"raw","security":"reality","realitySettings":{"target":%q,"serverNames":["pilot.example"],"privateKey":%q,"shortIds":["0123456789abcdef"]}}}],"outbounds":[{"protocol":"freedom","settings":{"finalRules":[{"action":"allow"}]}}]}`, serverPort, users[0], users[1], decoy.Addr().String(), private)
	if statsAddr != "" {
		server = fmt.Sprintf(`{"api":{"tag":"api","listen":%q,"services":["StatsService"]},"stats":{},"policy":{"levels":{"0":{"statsUserUplink":true,"statsUserDownlink":true}}},%s`, statsAddr, server[1:])
	}
	target := endpoint.Addr().(*net.TCPAddr)
	client := func(port fmt.Stringer, user string) string {
		return fmt.Sprintf(`{"inbounds":[{"listen":"127.0.0.1","port":%s,"protocol":"dokodemo-door","settings":{"address":"127.0.0.1","port":%d,"network":"tcp,udp"}}],"outbounds":[{"protocol":"vless","settings":{"vnext":[{"address":"127.0.0.1","port":%d,"users":[{"id":%q,"encryption":"none","flow":"xtls-rprx-vision"}]}]},"mux":{"enabled":true,"concurrency":-1,"xudpConcurrency":8},"streamSettings":{"network":"raw","security":"reality","realitySettings":{"fingerprint":"chrome","serverName":"pilot.example","password":%q,"shortId":"0123456789abcdef"}}}]}`, port.String(), target.Port, serverPort, user, public)
	}
	configs := []string{server, client(aPort, users[0]), client(bPort, users[1])}
	if bench != nil {
		b.serverPort = int(serverPort)
		configs[1] = strings.Replace(configs[1], `"xudpConcurrency":8`, fmt.Sprintf(`"xudpConcurrency":%d`, xudpConcurrency), 1)
		b.ports = []string{aPort.String(), bPort.String()}
		if accounts > 2 {
			configs[0], configs[1] = b.extraAccounts(server, configs[1], users[0], accounts)
		}
		if binary := os.Getenv("XRAY_BENCH_BINARY"); binary != "" {
			if !filepath.IsAbs(binary) {
				t.Fatal("XRAY_BENCH_BINARY must be an absolute path")
			}
			if _, err := os.Stat(binary); err != nil {
				t.Fatal(err)
			}
			original := testBinaryPath
			testBinaryPath = binary
			defer func() { testBinaryPath = original }()
		}
	}
	if err := BuildXray(); err != nil {
		t.Fatal(err)
	}
	var serverProc []*exec.Cmd
	for index, raw := range configs {
		if !json.Valid([]byte(raw)) {
			t.Fatal("invalid fixture JSON")
		}
		cfg, err := serial.LoadJSONConfig(strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		proc, err := InitializeServerConfigs(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if index == 0 {
			serverProc = proc
			t.Cleanup(func() {
				if serverProc != nil {
					CloseAllServers(serverProc)
				}
			})
		} else {
			t.Cleanup(func() { CloseAllServers(proc) })
		}
		// Only the server exposes the local control socket.
		t.Setenv("XRAY_ACCOUNT_CAP_SOCKET", "")
		t.Setenv("XRAY_FAIR_SHARE_MBPS", "")
	}

	control := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}}
	defer control.CloseIdleConnections()
	if bench != nil {
		b.pid = serverProc[0].Process.Pid
		b.control = control
		bench(b)
		return
	}
	update := func(revision, up, down, wantStatus int) map[string]any {
		t.Helper()
		body := fmt.Sprintf(`{"user":"101","revision":%d,"uploadMbps":%d,"downloadMbps":%d,"expiresAt":%q}`,
			revision, up, down, time.Now().UTC().Add(3*time.Minute).Format(time.RFC3339))
		request, err := http.NewRequest(http.MethodPut, "http://local/v1/account-cap", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		response, err := control.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != wantStatus {
			raw, _ := io.ReadAll(response.Body)
			t.Fatalf("policy revision %d returned %d: %s", revision, response.StatusCode, raw)
		}
		var result map[string]any
		if wantStatus == http.StatusOK {
			if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}

	transfer := func(ctx context.Context, port string, op byte) error {
		conn, err := (&tls.Dialer{Config: &tls.Config{
			InsecureSkipVerify: true, // Ephemeral local fixture certificate.
			ServerName:         "pilot.example", MinVersion: tls.VersionTLS13,
		}}).DialContext(ctx, "tcp", "127.0.0.1:"+port)
		if err != nil {
			return err
		}
		defer conn.Close()
		if deadline, ok := ctx.Deadline(); ok {
			conn.SetDeadline(deadline)
		}
		if _, err := conn.Write([]byte{op}); err != nil {
			return err
		}
		if op == 'U' {
			if _, err := io.CopyN(conn, zeroReader{}, chunkFor(op)); err != nil {
				return err
			}
			var ack [1]byte
			_, err := io.ReadFull(conn, ack[:])
			return err
		}
		_, err = io.CopyN(io.Discard, conn, chunkFor(op))
		return err
	}

	round := func(op byte, rate int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		start := time.Now()
		var group errgroup.Group
		for range 2 {
			group.Go(func() error { return transfer(ctx, aPort.String(), op) })
		}
		bElapsed := make(chan time.Duration, 1)
		group.Go(func() error {
			start := time.Now()
			err := transfer(ctx, bPort.String(), op)
			bElapsed <- time.Since(start)
			return err
		})
		err := group.Wait()
		elapsed := time.Since(start)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		bTime := <-bElapsed
		want := time.Duration(float64(time.Second) * float64(2*chunkFor(op)) / float64(rate*125000))
		t.Logf("%c: capped pair %s, unrestricted account %s, expected %s", op, elapsed, bTime, want)
		if elapsed < want*9/10 || elapsed > want*3/2 || bTime >= want*3/4 {
			t.Fatalf("unexpected throughput: A=%s, B=%s, expected A≈%s", elapsed, bTime, want)
		}
	}
	// Keep an authenticated, already-open connection alive across the policy change.
	old, err := tls.Dial("tcp", "127.0.0.1:"+aPort.String(), &tls.Config{
		InsecureSkipVerify: true,
		ServerName:         "pilot.example",
		MinVersion:         tls.VersionTLS13,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if state := update(1, 5, 20, http.StatusOK); state["uncappedSessions"] != float64(1) {
		t.Fatalf("should report the existing session as waiting: %v", state)
	}
	old.Close()
	round('D', 20)
	round('U', 5)

	for _, port := range []fmt.Stringer{aPort, bPort} {
		conn, err := net.Dial("udp", "127.0.0.1:"+port.String())
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		payload := make([]byte, 1200)
		reply := make([]byte, len(payload))
		start := time.Now()
		for i := range 256 {
			payload[0] = byte(i)
			if _, err := conn.Write(payload); err != nil {
				conn.Close()
				t.Fatal(err)
			}
			n, err := conn.Read(reply)
			if err != nil || n != len(payload) || reply[0] != payload[0] {
				conn.Close()
				t.Fatalf("XUDP relay on %s: got %d bytes, %v", port, n, err)
			}
		}
		elapsed := time.Since(start)
		conn.Close()
		if port.String() == aPort.String() && elapsed < 350*time.Millisecond {
			t.Fatalf("XUDP exceeded the account upload cap: %s", elapsed)
		}
	}
	update(2, 0, 0, http.StatusOK)
	update(1, 5, 20, http.StatusConflict)
	CloseAllServers(serverProc)
	serverProc = nil
	if err := os.Remove(socket); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	t.Setenv("XRAY_ACCOUNT_CAP_SOCKET", socket)
	cfg, err := serial.LoadJSONConfig(strings.NewReader(server))
	if err != nil {
		t.Fatal(err)
	}
	serverProc, err = InitializeServerConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	control.CloseIdleConnections()
	update(1, 5, 20, http.StatusConflict)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := transfer(ctx, aPort.String(), 'D'); err != nil {
		t.Fatalf("account remained capped after revocation: %v", err)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func pilotCert(t *testing.T) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"pilot.example"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	priv, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv})
}
