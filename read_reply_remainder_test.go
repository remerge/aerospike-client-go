package aerospike

import (
	"encoding/binary"
	"net"
	"testing"
)

func protoHeader(version, msgType, size int64) []byte {
	header := make([]byte, 8)
	binary.BigEndian.PutUint64(header, uint64(version<<56|msgType<<48|size))
	return header
}

func pipeConnection(t *testing.T, reply []byte) *Connection {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	go func() {
		server.Write(reply)
		server.Close()
	}()
	return &Connection{conn: client, requestSent: true}
}

func TestReadReplyRemainderAcceptsValidHeaders(t *testing.T) {
	cases := map[string]struct {
		msgType int64
		size    int64
	}{
		"message":            {_AS_MSG_TYPE, 22},
		"large message":      {_AS_MSG_TYPE, 4096},
		"compressed message": {_AS_MSG_TYPE_COMPRESSED, 8},
		"max buffer size":    {_AS_MSG_TYPE, int64(MaxBufferSize)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			conn := pipeConnection(t, protoHeader(_CL_MSG_VERSION, tc.msgType, tc.size))

			remaining, ok := conn.readReplyRemainder()

			if !ok || remaining != tc.size {
				t.Fatalf("got (%d, %v), want (%d, true)", remaining, ok, tc.size)
			}
		})
	}
}

func TestReadReplyRemainderRejectsInvalidHeaders(t *testing.T) {
	cases := map[string][]byte{
		"wrong version":         protoHeader(1, _AS_MSG_TYPE, 100),
		"unknown type":          protoHeader(_CL_MSG_VERSION, 1, 100),
		"message under header":  protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, 21),
		"compressed under size": protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE_COMPRESSED, 7),
		"oversize":              protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, int64(MaxBufferSize)+1),
		"partial header":        protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, 100)[:4],
		"no reply":              {},
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			conn := pipeConnection(t, reply)

			_, ok := conn.readReplyRemainder()

			if ok {
				t.Fatal("got ok, want rejection")
			}
		})
	}
}

func TestReadReplyRemainderRejectsUnsentRequest(t *testing.T) {
	conn := pipeConnection(t, protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, 100))
	conn.requestSent = false

	_, ok := conn.readReplyRemainder()

	if ok {
		t.Fatal("got ok, want rejection")
	}
}

func TestReadReplyRemainderUsesKnownReplySize(t *testing.T) {
	conn := &Connection{expectedReceived: 130, totalReceived: 40}

	remaining, ok := conn.readReplyRemainder()

	if !ok || remaining != 90 {
		t.Fatalf("got (%d, %v), want (90, true)", remaining, ok)
	}
}

func TestReadReplyRemainderRejectsPartlyReadReply(t *testing.T) {
	conn := pipeConnection(t, protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, 100))
	conn.totalReceived = 4

	_, ok := conn.readReplyRemainder()

	if ok {
		t.Fatal("got ok, want rejection")
	}
}

func TestReadReplyRemainderRejectsOverreadReply(t *testing.T) {
	conn := &Connection{expectedReceived: 40, totalReceived: 130}

	_, ok := conn.readReplyRemainder()

	if ok {
		t.Fatal("got ok, want rejection")
	}
}
