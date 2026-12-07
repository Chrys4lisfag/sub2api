// Package telemetry simulates the Clearcut logging the Antigravity CLI
// (agy 1.5.25) sends to play.googleapis.com/log, so the relay's traffic
// matches what Google expects of a real CLI session.
//
// The wire format is hand-rolled protobuf (wire_envelope.playlog from the
// CLI's embedded descriptors): no generated code, no dependencies. Only the
// field numbers, ordering and nesting observed in the 2026-12-06 capture of
// agy 1.5.25 are reproduced; see FIELD notes in the sub2api AGENT evidence.
package telemetry

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// buf is a minimal protobuf writer. Fields are appended in the order the real
// client emits them, which is the wire order the capture shows.
type buf struct{ b []byte }

func (w *buf) varint(field uint64, v uint64) {
	w.tag(field, 0)
	var t [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(t[:], v)
	w.b = append(w.b, t[:n]...)
}

// signed writes a varint with protobuf sign extension, so -1 becomes the same
// 10-byte 18446744073709551615 the capture shows for unset step indexes.
func (w *buf) signed(field uint64, v int64) {
	w.varint(field, uint64(v))
}

func (w *buf) bytes(field uint64, v []byte) {
	w.tag(field, 2)
	w.varintLen(uint64(len(v)))
	w.b = append(w.b, v...)
}

func (w *buf) str(field uint64, s string) {
	w.bytes(field, []byte(s))
}

// msg writes a length-delimited nested message built by fn.
func (w *buf) msg(field uint64, fn func(*buf)) {
	var inner buf
	fn(&inner)
	w.tag(field, 2)
	w.varintLen(uint64(len(inner.b)))
	w.b = append(w.b, inner.b...)
}

func (w *buf) tag(field, wire uint64) {
	var t [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(t[:], field<<3|wire)
	w.b = append(w.b, t[:n]...)
}

func (w *buf) varintLen(l uint64) {
	var t [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(t[:], l)
	w.b = append(w.b, t[:n]...)
}

func (w *buf) raw() []byte { return w.b }

// reader is the matching minimal decoder, for tests: it walks the same wire
// format and hands back raw field bytes so tests can assert on them.
type reader struct {
	b []byte
	i int
}

var errWire = errors.New("telemetry: bad wire format")

// next returns the next field number, its wire type, and its raw value
// (varints as uint64, length-delimited as bytes). ok is false at the end.
func (r *reader) next() (field uint64, wire uint64, value uint64, data []byte, ok bool, err error) {
	if r.i >= len(r.b) {
		return 0, 0, 0, nil, false, nil
	}
	tag, n := binary.Uvarint(r.b[r.i:])
	if n <= 0 {
		return 0, 0, 0, nil, false, errWire
	}
	r.i += n
	field, wire = tag>>3, tag&7
	switch wire {
	case 0:
		v, n := binary.Uvarint(r.b[r.i:])
		if n <= 0 {
			return 0, 0, 0, nil, false, errWire
		}
		r.i += n
		return field, 0, v, nil, true, nil
	case 2:
		l, n := binary.Uvarint(r.b[r.i:])
		if n <= 0 || r.i+n+int(l) > len(r.b) {
			return 0, 0, 0, nil, false, errWire
		}
		r.i += n
		data = r.b[r.i : r.i+int(l)]
		r.i += int(l)
		return field, 2, 0, data, true, nil
	case 1:
		if r.i+8 > len(r.b) {
			return 0, 0, 0, nil, false, errWire
		}
		v := binary.LittleEndian.Uint64(r.b[r.i:])
		r.i += 8
		return field, 1, v, nil, true, nil
	case 5:
		if r.i+4 > len(r.b) {
			return 0, 0, 0, nil, false, errWire
		}
		v := uint64(binary.LittleEndian.Uint32(r.b[r.i:]))
		r.i += 4
		return field, 5, v, nil, true, nil
	}
	return 0, 0, 0, nil, false, fmt.Errorf("%w: wire type %d", errWire, wire)
}

// Fields returns every (field, value-bytes) pair in order; varint fields are
// returned in their encoded form as data.
func Fields(b []byte) ([][2][]byte, error) {
	r := &reader{b: b}
	var out [][2][]byte
	for {
		f, wire, v, data, ok, err := r.next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return out, nil
		}
		key := make([]byte, binary.MaxVarintLen64)
		n := binary.PutUvarint(key[:], f)
		if wire == 0 {
			val := make([]byte, binary.MaxVarintLen64)
			m := binary.PutUvarint(val[:], v)
			out = append(out, [2][]byte{key[:n], val[:m]})
		} else if wire == 2 {
			out = append(out, [2][]byte{key[:n], data})
		}
	}
}
