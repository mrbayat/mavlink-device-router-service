package mtls

import "testing"

func TestParseIdentitiesRejectsBadRecords(t *testing.T) {
	fp := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	fp2 := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	ok := []byte("identities:\n  - id: device-a\n    role: dm_link\n    fingerprint: " + fp + "\n")
	if _, err := ParseIdentities(ok); err != nil {
		t.Fatal(err)
	}
	cases := []string{
		"identities:\n  - id: \"\"\n    role: dm_link\n    fingerprint: " + fp + "\n",
		"identities:\n  - id: device-a\n    role: router\n    fingerprint: " + fp + "\n",
		"identities:\n  - id: a\n    role: dm_link\n    fingerprint: " + fp + "\n  - id: a\n    role: gcs\n    fingerprint: " + fp2 + "\n",
		"identities:\n  - id: a\n    role: dm_link\n    fingerprint: " + fp + "\n  - id: b\n    role: gcs\n    fingerprint: " + fp + "\n",
	}
	for _, raw := range cases {
		if _, err := ParseIdentities([]byte(raw)); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}

func TestCheckLoopback(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:0", "localhost:9443", "[::1]:1"} {
		if err := checkLoopback(addr); err != nil {
			t.Fatalf("%s: %v", addr, err)
		}
	}
	for _, addr := range []string{"0.0.0.0:443", ":443", "192.168.1.1:80", "example.com:443"} {
		if err := checkLoopback(addr); err != ErrNotLoopback {
			t.Fatalf("%s: %v", addr, err)
		}
	}
}
