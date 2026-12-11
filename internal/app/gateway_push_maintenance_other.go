//go:build !linux || !amd64

package app

import "io"

func holdOfflineGatewaySQLite(string) (io.Closer, error) {
	return nil, errBootstrapCustody
}
