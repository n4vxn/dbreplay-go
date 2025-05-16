// Package capture records a concurrent workload against an engine.Store and
// serialises it into a replayable binary trace.
package capture

import (
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"

	"github.com/n4vxn/dbreplay-go/pkg/engine"
)

// Op identifies the kind of a captured call.
type Op uint8

const (
	Read  Op = 1
	Write Op = 2
)

// Call is one captured database call. WaitForSCN is the SCN observed before
// the call ran, CommitSCN its commit (or finishing) SCN, and ResultHash the
// digest of what a production read returned.
type Call struct {
	Op         Op
	Session    uint32
	WaitForSCN int64
	CommitSCN  int64
	Key        string
	Val        string
	ResultHash uint64
}

// wireHeader is the 37-byte fixed header: Op, Session, WaitForSCN, CommitSCN,
// KeyLen, ValLen, ResultHash, big endian, followed by Key and Val bytes.
type wireHeader struct {
	Op         uint8
	Session    uint32
	WaitForSCN int64
	CommitSCN  int64
	KeyLen     uint32
	ValLen     uint32
	ResultHash uint64
}

// Encode writes calls in the trace format.
func Encode(calls []Call, w io.Writer) error {
	for _, c := range calls {
		h := wireHeader{byte(c.Op), c.Session, c.WaitForSCN, c.CommitSCN,
			uint32(len(c.Key)), uint32(len(c.Val)), c.ResultHash}
		if err := binary.Write(w, binary.BigEndian, h); err != nil {
			return err
		}
		if _, err := io.WriteString(w, c.Key+c.Val); err != nil {
			return err
		}
	}
	return nil
}

// Decode reads every call from a trace stream.
func Decode(r io.Reader) ([]Call, error) {
	var calls []Call
	for {
		var h wireHeader
		if err := binary.Read(r, binary.BigEndian, &h); err != nil {
			if err == io.EOF {
				return calls, nil
			}
			return nil, err
		}
		body := make([]byte, int(h.KeyLen)+int(h.ValLen))
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
		calls = append(calls, Call{Op(h.Op), h.Session, h.WaitForSCN, h.CommitSCN,
			string(body[:h.KeyLen]), string(body[h.KeyLen:]), h.ResultHash})
	}
}

// keySpace bounds the distinct keys so sessions collide often enough to create
// real dependencies; valuePayload stands in for a row body so hashing a read
// result does work proportional to the data the call touches.
const keySpace = 8

var valuePayload = strings.Repeat("x", 8192)

// Capture runs sessions concurrent clients against store and returns the trace
// in commit order. Each session owns a generator seeded from seed+session.
func Capture(store *engine.Store, sessions, opsPerSession int, seed int64) ([]Call, error) {
	if sessions < 1 || opsPerSession < 1 {
		return nil, fmt.Errorf("capture: sessions and ops must be positive")
	}
	perSession := make([][]Call, sessions)
	var wg sync.WaitGroup
	for id := 0; id < sessions; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(id)))
			local := make([]Call, 0, opsPerSession)
			for j := 0; j < opsPerSession; j++ {
				key := fmt.Sprintf("k%d", rng.Intn(keySpace))
				wait := store.SCN()
				if rng.Intn(4) == 0 {
					val := fmt.Sprintf("s%d.%d%s", id, j, valuePayload)
					local = append(local, Call{Op: Write, Session: uint32(id), WaitForSCN: wait,
						CommitSCN: store.Put(key, val), Key: key, Val: val})
					continue
				}
				val, ok := store.GetAt(key, wait)
				local = append(local, Call{Op: Read, Session: uint32(id), WaitForSCN: wait,
					CommitSCN: store.SCN(), Key: key, ResultHash: engine.HashValue(val, ok)})
			}
			perSession[id] = local
		}(id)
	}
	wg.Wait()
	calls := make([]Call, 0, sessions*opsPerSession)
	for _, s := range perSession {
		calls = append(calls, s...)
	}
	// Commit SCN is the trace clock; reads tie with concurrent writes, and the
	// wait SCN breaks ties in favour of the write that satisfied them.
	sort.SliceStable(calls, func(i, j int) bool {
		if calls[i].CommitSCN != calls[j].CommitSCN {
			return calls[i].CommitSCN < calls[j].CommitSCN
		}
		return calls[i].WaitForSCN < calls[j].WaitForSCN
	})
	return calls, nil
}
