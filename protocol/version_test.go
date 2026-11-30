package protocol

import "testing"

func TestHealthAcceptsOnlyCurrentProtocolVersion(t *testing.T) {
	if !HealthProtocolVersion("26").Valid() {
		t.Fatal("current protocol version rejected")
	}
	if HealthProtocolVersion("25").Valid() {
		t.Fatal("previous protocol version accepted")
	}
}
