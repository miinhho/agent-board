package config

import "crypto/tls"

// Deployment is the common local startup input. Transport-specific peer
// admission and role policy are supplied separately by each input format.
type Deployment[R comparable] struct {
	Roles     []R
	Databases map[R]Database
	Listen    string
	RPCTLS    *tls.Config
}
