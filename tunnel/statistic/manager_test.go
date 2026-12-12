package statistic

import "testing"

func TestManagerPerNodeTrafficAccounting(t *testing.T) {
	m := &Manager{}
	m.PushUploaded("Node-A", 120)
	m.PushDownloaded("Node-A", 480)
	m.PushUploaded("DIRECT", 50)
	m.PushDownloaded("DIRECT", 100)

	stats := m.NodeTraffic()
	if stats["Node-A"].Upload != 120 || stats["Node-A"].Download != 480 {
		t.Fatalf("unexpected Node-A stats: %+v", stats["Node-A"])
	}
	if stats["DIRECT"].Upload != 50 || stats["DIRECT"].Download != 100 {
		t.Fatalf("unexpected DIRECT stats: %+v", stats["DIRECT"])
	}

	m.ResetStatistic()
	if len(m.NodeTraffic()) != 0 {
		t.Fatalf("expected ResetStatistic to clear per-node counters, got %d", len(m.NodeTraffic()))
	}
}
