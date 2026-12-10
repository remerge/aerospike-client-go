package aerospike

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

type timeoutNetErr struct{}

func (timeoutNetErr) Error() string   { return "i/o timeout" }
func (timeoutNetErr) Timeout() bool   { return true }
func (timeoutNetErr) Temporary() bool { return true }

func TestTimeoutOr(t *testing.T) {
	cases := []struct {
		err  error
		want connFailReason
	}{
		{newError(types.TIMEOUT), cfrReadTimeout},
		{newError(types.NETWORK_ERROR), cfrReadError},
		{timeoutNetErr{}, cfrReadTimeout},
		{os.ErrDeadlineExceeded, cfrReadTimeout},
		{io.EOF, cfrReadError},
		{errors.New("connection reset by peer"), cfrReadError},
	}
	for _, c := range cases {
		if got := timeoutOr(c.err, cfrReadTimeout, cfrReadError); got != c.want {
			t.Errorf("%v: got %s, want %s", c.err, connFailReasonNames[got], connFailReasonNames[c.want])
		}
	}
}

func TestConnectionFailedReasonsStats(t *testing.T) {
	ns := newNodeStats(nil)
	ns.connectionFailed(cfrDial)
	ns.connectionFailed(cfrReadTimeout)
	ns.connectionFailed(cfrReadTimeout)

	agg := newNodeStats(nil)
	agg.aggregate(ns.getAndReset())
	if ns.ConnectionsFailed.Get() != 0 || ns.ConnectionsFailedReasons[cfrReadTimeout].Get() != 0 {
		t.Fatal("getAndReset did not reset")
	}

	b, err := json.Marshal(agg.clone())
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Failed  int            `json:"connections-failed"`
		Reasons map[string]int `json:"connections-failed-reasons"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if raw.Failed != 3 || raw.Reasons["dial"] != 1 || raw.Reasons["read_timeout"] != 2 || len(raw.Reasons) != int(cfrCount) {
		t.Fatalf("unexpected stats: %+v", raw)
	}

	back := newNodeStats(nil)
	if err := json.Unmarshal(b, back); err != nil {
		t.Fatal(err)
	}
	if back.ConnectionsFailedReasons[cfrReadTimeout].Get() != 2 {
		t.Fatal("unmarshal lost reasons")
	}
}
