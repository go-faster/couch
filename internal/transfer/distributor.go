package transfer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/go-faster/couch/internal/protocol"
)

// Send streams the blob in sequence and checks that it matches manifest.
// The write function must consume each datagram before returning.
func Send(ctx context.Context, manifest protocol.Manifest, src io.Reader, write func([]byte) error) error {
	return SendWithAccounting(ctx, manifest, src, write, nil)
}

// SendWithAccounting is [Send] with an optional callback for successfully written datagrams.
func SendWithAccounting(ctx context.Context, manifest protocol.Manifest, src io.Reader, write func([]byte) error, count func(size uint64, parity bool)) error {
	return SendProtected(ctx, manifest, nil, src, write, count)
}

// SendProtected sends a transfer using its matching protection, or nil for v1.
func SendProtected(ctx context.Context, manifest protocol.Manifest, protection *protocol.Protection, src io.Reader, write func([]byte) error, count func(size uint64, parity bool)) error {
	if manifest.Encrypted != (protection != nil) || protection != nil && !protection.Matches(manifest) {
		return errors.New("multicast protection does not match the manifest")
	}
	hash := sha256.New()
	var datagram [protocol.MaxDatagramSize]byte
	var payload [protocol.ChunkSize]byte
	emit := func(p protocol.Packet) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var encoded []byte
		if protection == nil {
			encoded = p.AppendTo(datagram[:0])
		} else {
			var err error
			encoded, err = protection.Seal(datagram[:0], p)
			if err != nil {
				return err
			}
		}
		if err := write(encoded); err != nil {
			return err
		}
		if count != nil {
			count(uint64(len(encoded)), p.Parity)
		}
		return nil
	}
	var parity *paritySender
	if manifest.FECBlockCount() > 0 {
		var err error
		parity, err = newParitySender(manifest.ChunkSize())
		if err != nil {
			return err
		}
	}
	total := manifest.ChunkCount()
	for sequence := range total {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := payload[:manifest.ChunkLen(sequence)]
		if _, err := io.ReadFull(src, chunk); err != nil {
			return fmt.Errorf("read chunk %d: %w", sequence, err)
		}
		_, _ = hash.Write(chunk)
		p := protocol.Packet{TransferID: manifest.TransferID, Sequence: sequence, Payload: chunk}
		if err := emit(p); err != nil {
			return fmt.Errorf("send chunk %d: %w", sequence, err)
		}
		if parity != nil {
			if err := parity.add(p, sequence == total-1, emit); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := io.ReadFull(src, payload[:1]); err != io.EOF {
		if err != nil {
			return fmt.Errorf("check end of source: %w", err)
		}
		return errors.New("source exceeds manifest size")
	}
	return verifyDigest(manifest, [sha256.Size]byte(hash.Sum(nil)))
}
