package protocol

import (
	"encoding/binary"
	"errors"
)

const (
	Version         = 1
	parityMarker    = 2
	MaxDatagramSize = 1200
	transferIDSize  = 16
	sequenceOffset  = 1 + transferIDSize
	headerSize      = sequenceOffset + 4
	ChunkSize       = MaxDatagramSize - headerSize
)

// TransferID identifies one multicast transfer.
type TransferID [transferIDSize]byte

// Packet carries a data chunk or a Reed–Solomon parity shard.
type Packet struct {
	TransferID TransferID
	Sequence   uint32
	Payload    []byte
	Parity     bool
}

// AppendTo appends the wire encoding of p to dst.
func (p Packet) AppendTo(dst []byte) []byte {
	marker := byte(Version)
	if p.Parity {
		marker = parityMarker
	}
	dst = appendHeader(dst, marker, p.TransferID, p.Sequence)
	return append(dst, p.Payload...)
}

func appendHeader(dst []byte, marker byte, id TransferID, sequence uint32) []byte {
	dst = append(dst, marker)
	dst = append(dst, id[:]...)
	return binary.BigEndian.AppendUint32(dst, sequence)
}

// ParsePacket decodes one datagram. The payload aliases datagram.
func ParsePacket(datagram []byte) (Packet, error) {
	if len(datagram) <= headerSize || len(datagram) > MaxDatagramSize {
		return Packet{}, errors.New("invalid datagram length")
	}
	marker := datagram[0]
	if marker != Version && marker != parityMarker {
		return Packet{}, errors.New("unsupported packet marker")
	}
	if marker == parityMarker && len(datagram) != MaxDatagramSize {
		return Packet{}, errors.New("invalid parity datagram length")
	}
	return Packet{
		TransferID: TransferID(datagram[1:sequenceOffset]),
		Sequence:   binary.BigEndian.Uint32(datagram[sequenceOffset:headerSize]),
		Payload:    datagram[headerSize:],
		Parity:     marker == parityMarker,
	}, nil
}
