package listener

import (
	"net"
	"testing"
)

// A mixed listener is usable only when both protocols have been bound.
func TestMixedBindFailureDoesNotPublishPartialListener(t *testing.T) {
	defer StopListener()
	blocker, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()
	port := blocker.LocalAddr().(*net.UDPAddr).Port
	if ReCreateMixed(port, nil) == nil || GetPorts().MixedPort != 0 {
		t.Fatal("UDP conflict advertised a usable mixed port")
	}
	probe, err := net.Listen("tcp4", blocker.LocalAddr().String())
	if err != nil {
		t.Fatalf("TCP socket leaked after UDP failure: %v", err)
	}
	probe.Close()
	blocker.Close()
	if err := ReCreateMixed(port, nil); err != nil {
		t.Fatal(err)
	}
	if GetPorts().MixedPort != port {
		t.Fatal("retry did not publish the port")
	}
	other, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if ReCreateMixed(other.Addr().(*net.TCPAddr).Port, nil) == nil || GetPorts().MixedPort != port {
		t.Fatal("failed update lost the working listener")
	}
	if err := ReCreateMixed(0, nil); err != nil || GetPorts().MixedPort != 0 {
		t.Fatal("disable did not release the pair")
	}
}
