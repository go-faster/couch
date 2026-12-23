package protocol

import (
	"encoding/binary"
	"errors"
)

const probeMarker = 3

// Probe is a numbered multicast reachability check.
type Probe struct {
	TransferID TransferID
	Sequence   uint32
	Challenge  [16]byte
}

// AppendTo appends the wire encoding of p to dst.
func (p Probe) AppendTo(dst []byte) []byte {
	dst = appendHeader(dst, probeMarker, p.TransferID, p.Sequence)
	return append(dst, p.Challenge[:]...)
}

// ParseProbe decodes a multicast probe datagram.
func ParseProbe(datagram []byte) (Probe, error) {
	if len(datagram) != headerSize+len(Probe{}.Challenge) || datagram[0] != probeMarker {
		return Probe{}, errors.New("invalid multicast probe")
	}
	return Probe{
		TransferID: TransferID(datagram[1:sequenceOffset]),
		Sequence:   binary.BigEndian.Uint32(datagram[sequenceOffset:headerSize]),
		Challenge:  [16]byte(datagram[headerSize:]),
	}, nil
}
