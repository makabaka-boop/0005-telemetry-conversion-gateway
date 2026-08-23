package service

import (
	"context"

	"telemetry-gateway/internal/store"
)

// DeviceMetrics aggregates normalized metrics for a device across its latest
// job runs (idempotent reruns are not double-counted).
func (s *Service) DeviceMetrics(ctx context.Context, deviceID string) ([]store.DeviceMetric, error) {
	return s.repo.AggregateDeviceMetrics(ctx, deviceID)
}
