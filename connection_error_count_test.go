package aerospike

import (
	"io"
	"net"
	"os"
	"testing"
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
