package aerospike

import (
	"errors"
	"net"

	"github.com/aerospike/aerospike-client-go/v8/types"

	iatomic "github.com/aerospike/aerospike-client-go/v8/internal/atomic"
)

type connFailReason int

const (
	cfrDial connFailReason = iota
	cfrLogin
	cfrSetTimeout
	cfrSetDeadline
	cfrWriteTimeout
	cfrWriteError
	cfrReadTimeout
	cfrReadError
	cfrCount
)

var connFailReasonNames = [cfrCount]string{
	"dial", "login", "set_timeout", "set_deadline",
	"write_timeout", "write_error", "read_timeout", "read_error",
}

type connFailCounts [cfrCount]iatomic.Int

func (c *connFailCounts) clone(reset bool) (res connFailCounts) {
	for i := range c {
		if reset {
			res[i] = c[i].CloneAndSet(0)
		} else {
			res[i] = c[i].Clone()
		}
	}
	return res
}

func (c *connFailCounts) add(o *connFailCounts) {
	for i := range c {
		c[i].AddAndGet(o[i].Get())
	}
}

func (c *connFailCounts) toMap() map[string]int {
	res := make(map[string]int, cfrCount)
	for i := range c {
		res[connFailReasonNames[i]] = c[i].Get()
	}
	return res
}

func (c *connFailCounts) fromMap(m map[string]int) {
	for i := range c {
		c[i].Set(m[connFailReasonNames[i]])
	}
}

func (ns *nodeStats) connectionFailed(r connFailReason) {
	ns.ConnectionsFailed.IncrementAndGet()
	ns.ConnectionsFailedReasons[r].IncrementAndGet()
}

func timeoutOr(err error, timeout, other connFailReason) connFailReason {
	var nerr net.Error
	if errors.As(err, &nerr) && nerr.Timeout() {
		return timeout
	}
	if aerr, ok := err.(Error); ok && aerr.Matches(types.TIMEOUT) {
		return timeout
	}
	return other
}
