package yaml

import "testing"

func TestRealityID(t *testing.T) {
	for _, id := range []string{"1234e123", "00123456", "0123abcd", "12345678", "0011223344556677"} {
		for _, scalar := range []string{id, "'" + id + "'"} {
			var cfg map[string]any
			err := Unmarshal([]byte("reality-opts: {short-id: "+scalar+"}\nport: 8443\nshort-id: 91\n"), &cfg)
			if err != nil {
				t.Fatal(err)
			}
			if cfg["reality-opts"].(map[string]any)["short-id"] != id || cfg["port"] != 8443 || cfg["short-id"] != 91 {
				t.Fatalf("unexpected types for %q: %#v", scalar, cfg)
			}
		}
	}
}
