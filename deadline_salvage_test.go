package aerospike

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

func TestReadAfterDeadlineKeepsConnectionForSalvage(t *testing.T) {
	node := &Node{name: "A", host: NewHost("127.0.0.1", 3000), stats: *newNodeStats(nil), cluster: &Cluster{clientPolicy: new(atomic.Pointer[ClientPolicy])}}
	client, server := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	conn := &Connection{conn: client, node: node, requestSent: true}
	conn.deadline = time.Now().Add(-time.Millisecond)

	_, err := conn.Read(make([]byte, 8), 8)

	if err == nil || !err.Matches(types.TIMEOUT) {
		t.Fatalf("err = %v, want TIMEOUT", err)
	}
	if ae, ok := err.(*AerospikeError); !ok || ae.Node != node {
		t.Fatalf("err = %#v, want *AerospikeError with node %v", err, node)
	}
	if !conn.IsConnected() || !conn.salvageConnection {
		t.Fatalf("connected = %v, salvage = %v, want both true", conn.IsConnected(), conn.salvageConnection)
	}
	if got := node.stats.ConnectionsFailedReasons[cfrReadTimeout].Get(); got != 1 {
		t.Fatalf("read timeouts = %d, want 1", got)
	}
}
