package aerospike

import (
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

func TestErrToAerospikeErrCountsTimeoutsAndOtherErrors(t *testing.T) {
	node := &Node{name: "A", host: NewHost("127.0.0.1", 3000), stats: *newNodeStats(nil)}
	conn := &Connection{node: node}

	errToAerospikeErr(conn, os.ErrDeadlineExceeded)
	errToAerospikeErr(conn, io.EOF)
	errToAerospikeErr(conn, &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", net.ErrClosed)})

	if got := node.stats.ConnectionsTimeoutErrors.Get(); got != 1 {
		t.Fatalf("timeout errors = %d, want 1", got)
	}
	if got := node.stats.ConnectionsOtherErrors.Get(); got != 2 {
		t.Fatalf("other errors = %d, want 2", got)
	}
}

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
	if !conn.IsConnected() || !conn.salvageConnection {
		t.Fatalf("connected = %v, salvage = %v, want both true", conn.IsConnected(), conn.salvageConnection)
	}
	if got := node.stats.ConnectionsTimeoutErrors.Get(); got != 1 {
		t.Fatalf("timeout errors = %d, want 1", got)
	}
	if got := node.stats.ConnectionsOtherErrors.Get(); got != 0 {
		t.Fatalf("other errors = %d, want 0", got)
	}
}
