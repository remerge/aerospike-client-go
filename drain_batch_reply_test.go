package aerospike

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
)

func batchRecord(info3 byte, items ...[]byte) []byte {
	header := make([]byte, _MSG_REMAINING_HEADER_SIZE)
	header[0] = byte(_MSG_REMAINING_HEADER_SIZE)
	header[3] = info3
	binary.BigEndian.PutUint16(header[18:], uint16(len(items)))
	record := header
	for _, item := range items {
		length := make([]byte, 4)
		binary.BigEndian.PutUint32(length, uint32(len(item)))
		record = append(record, length...)
		record = append(record, item...)
	}
	return record
}

func batchMessage(records ...[]byte) []byte {
	body := bytes.Join(records, nil)
	return append(protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, int64(len(body))), body...)
}

func concat(parts ...[]byte) []byte {
	return bytes.Join(parts, nil)
}

var nextReply = []byte("next reply")

func expectNextReply(t *testing.T, conn *Connection) {
	t.Helper()
	rest, err := io.ReadAll(conn.conn)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rest, nextReply) {
		t.Fatalf("left %q on the connection, want %q", rest, nextReply)
	}
}

func TestDrainBatchReplyReadsUntilLastRecord(t *testing.T) {
	cases := map[string][]byte{
		"last record in its own message": concat(
			batchMessage(batchRecord(0, []byte("key")), batchRecord(0)),
			batchMessage(batchRecord(byte(_INFO3_LAST))),
		),
		"last record after other records": batchMessage(batchRecord(0, []byte("key")), batchRecord(byte(_INFO3_LAST))),
		"last record with fields":         batchMessage(batchRecord(byte(_INFO3_LAST), []byte("error detail"))),
		"empty message before last":       concat(protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, 0), batchMessage(batchRecord(byte(_INFO3_LAST)))),
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			conn := pipeConnection(t, concat(reply, nextReply))

			ok := conn.drainBatchReply()

			if !ok {
				t.Fatal("got rejection, want ok")
			}
			expectNextReply(t, conn)
		})
	}
}

func TestDrainBatchReplySkipsRestOfPartlyReadMessage(t *testing.T) {
	conn := pipeConnection(t, concat(bytes.Repeat([]byte{0xff}, 60), batchMessage(batchRecord(byte(_INFO3_LAST))), nextReply))
	conn.batchMessageStart = 0
	conn.batchMessageEnd = 100
	conn.totalReceived = 40

	ok := conn.drainBatchReply()

	if !ok {
		t.Fatal("got rejection, want ok")
	}
	expectNextReply(t, conn)
}

func TestDrainBatchReplyRejectsInvalidReplies(t *testing.T) {
	last := batchRecord(byte(_INFO3_LAST))
	overlongField := batchRecord(0, []byte("key"))
	binary.BigEndian.PutUint32(overlongField[_MSG_REMAINING_HEADER_SIZE:], 100)
	cases := map[string][]byte{
		"no reply":                  {},
		"no last record":            batchMessage(batchRecord(0)),
		"partial header":            batchMessage(last)[:4],
		"partial body":              batchMessage(last)[:20],
		"wrong version":             concat(protoHeader(1, _AS_MSG_TYPE, int64(len(last))), last),
		"compressed message":        concat(protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE_COMPRESSED, int64(len(last))), last),
		"oversize":                  protoHeader(_CL_MSG_VERSION, _AS_MSG_TYPE, int64(MaxBufferSize)+1),
		"bytes after last record":   batchMessage(last, batchRecord(0)),
		"truncated record header":   batchMessage(last[:10]),
		"field longer than message": batchMessage(overlongField, last),
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			conn := pipeConnection(t, reply)

			ok := conn.drainBatchReply()

			if ok {
				t.Fatal("got ok, want rejection")
			}
		})
	}
}

func TestDrainBatchReplyRejectsUnsalvageableState(t *testing.T) {
	cases := map[string]struct {
		requestSent bool
		start, end  int64
		received    int64
	}{
		"request not sent":      {false, 0, 0, 0},
		"partly read header":    {true, 0, 0, 4},
		"compressed message":    {true, 0, -1, 0},
		"read past message end": {true, 0, 100, 130},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			conn := pipeConnection(t, batchMessage(batchRecord(byte(_INFO3_LAST))))
			conn.requestSent = tc.requestSent
			conn.batchMessageStart = tc.start
			conn.batchMessageEnd = tc.end
			conn.totalReceived = tc.received

			ok := conn.drainBatchReply()

			if ok {
				t.Fatal("got ok, want rejection")
			}
		})
	}
}
