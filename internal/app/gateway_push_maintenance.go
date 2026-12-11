package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/miinhho/agent-board/internal/gateway"
)

// MaintainGatewayPushSQLite is an offline operator entrypoint, not a listener.
// It holds the same directory lock as installed Gateway startup.
func MaintainGatewayPushSQLite(ctx context.Context, path string, out io.Writer, expected *gateway.OfflinePushRecord) string {
	lock, err := holdOfflineGatewaySQLite(path)
	if err != nil {
		return "state-custody"
	}
	defer func() { _ = lock.Close() }()
	if expected == nil {
		encoder := json.NewEncoder(out)
		err = gateway.InventoryColdSQLitePush(ctx, path, func(record gateway.OfflinePushRecord) error {
			return encoder.Encode(record)
		})
	} else {
		err = gateway.RetireColdSQLitePush(ctx, path, *expected)
	}
	switch {
	case err == nil:
		return ""
	case errors.Is(err, gateway.ErrConflict):
		return "record-changed"
	case errors.Is(err, gateway.ErrInvalid):
		return "record-invalid"
	default:
		return "state-unavailable"
	}
}
