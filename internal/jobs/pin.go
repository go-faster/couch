package jobs

import (
	"context"
	"errors"
	"fmt"
)

// pinRegistryImage records the selected manifest before acquiring layers.
// The serial worker owns the record until preparation returns.
func (s *Service) pinRegistryImage(ctx context.Context, entry *job, image string) error {
	if image == "" {
		return errors.New("empty resolved registry image")
	}
	if pinned := entry.record.Status.ResolvedImage; pinned != "" {
		if pinned != image {
			return errors.New("registry image changed after resolution")
		}
		return nil
	}
	next := entry.record
	next.Status.ResolvedImage = image
	if err := s.saveRecord(ctx, entry.record, next); err != nil {
		return fmt.Errorf("persist registry image: %w", err)
	}
	entry.record = next
	s.mu.Lock()
	entry.status.ResolvedImage = image
	s.mu.Unlock()
	return nil
}
