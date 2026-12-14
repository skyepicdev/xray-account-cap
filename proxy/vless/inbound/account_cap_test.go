package inbound

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAccountCapPolicyLifecycle(t *testing.T) {
	savedSocket := policySocket
	policySocket = "test-only"
	t.Cleanup(func() { policySocket = savedSocket; policies.Delete("8172") })
	limited, leave := enterAccountCap("8172")
	if limited {
		t.Fatal("account unexpectedly capped before applying policy")
	}

	put := func(policy capPolicy, status int) map[string]any {
		t.Helper()
		body, err := json.Marshal(policy)
		if err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		serveCap(response, httptest.NewRequest("PUT", "/v1/account-cap", strings.NewReader(string(body))))
		if response.Code != status {
			t.Fatalf("want status %d, got %d: %s", status, response.Code, response.Body)
		}
		var result map[string]any
		if status == 200 {
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	first := capPolicy{User: "8172", Revision: 1, Upload: 5, Download: 20, Expires: time.Now().Add(time.Minute)}
	if state := put(first, 200); state["uncappedSessions"] != float64(1) || state["active"] != true {
		t.Fatalf("missing active policy or existing-session count: %v", state)
	}
	leave()
	limited, leave = enterAccountCap("8172")
	defer leave()
	if !limited {
		t.Fatal("new session did not acquire the limiter")
	}
	if state := put(first, 200); state["uncappedSessions"] != float64(0) {
		t.Fatalf("closed session was not removed: %v", state)
	}
	revoke := capPolicy{User: "8172", Revision: 2}
	put(revoke, 200)
	put(first, 409)
	if bucket, _, _ := currentBucket("8172", true); bucket != nil {
		t.Fatal("revocation not visible to live capped connection")
	}

	first.Revision = 3
	first.Expires = time.Now().Add(80 * time.Millisecond)
	put(first, 200)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := waitForBytes(ctx, "8172", true, 4_000_000); err != nil {
		t.Fatal("expiry should unblock waiting data:", err)
	}
	if bucket, _, _ := currentBucket("8172", true); bucket != nil {
		t.Fatal("expired policy still throttles")
	}
}

func TestAccountCapReloadFromDisk(t *testing.T) {
	savedSocket := policySocket
	policySocket = filepath.Join(t.TempDir(), "control.sock")
	t.Cleanup(func() {
		policySocket = savedSocket
		policies.Delete("8173")
		policies.Delete("8174")
	})
	for _, policy := range []capPolicy{
		{User: "8173", Revision: 5, Upload: 5, Download: 20, Expires: time.Now().Add(time.Minute)},
		{User: "8174", Revision: 7, Upload: 5, Download: 20, Expires: time.Now().Add(-time.Minute)},
	} {
		if err := savePolicy(policy); err != nil {
			t.Fatal(err)
		}
		stat, err := os.Stat(filepath.Join(filepath.Dir(policySocket), policy.User+".policy.json"))
		if err != nil || stat.Mode().Perm() != 0600 {
			t.Fatalf("policy file must be private: %v", err)
		}
	}
	loadPolicies()
	if bucket, _, _ := currentBucket("8173", true); bucket == nil {
		t.Fatal("restart lost active policy")
	}
	if bucket, _, _ := currentBucket("8174", true); bucket != nil {
		t.Fatal("restart resurrected expired policy")
	}
}
