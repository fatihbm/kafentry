package metrics

import (
	"context"
	"time"
)

func (r *Reporter) StartMetadataAgeUpdater(ctx context.Context, snapshot func() (time.Time, bool)) {
	ticker := time.NewTicker(5 * time.Second)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refreshedAt, ok := snapshot()
				if !ok {
					continue
				}
				r.metadataAgeSeconds.Set(time.Since(refreshedAt).Seconds())
			}
		}
	}()
}
