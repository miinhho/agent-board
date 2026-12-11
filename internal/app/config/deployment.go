package config

import "crypto/tls"

// Deployment is the common local startup input. Transport-specific peer
// admission and role policy are supplied separately by each input format.
type Deployment struct {
	Roles          []Role
	Databases      map[Role]Database
	Listen         string
	RPCTLS         *tls.Config
	ExecutionPeers ExecutionPeers
}

// ExecutionPeers identifies the validated dependency layout for the selected
// Execution role, independent of how the input declares endpoints.
type ExecutionPeers struct {
	Workspace PeerMode
	Inbox     PeerMode
}

type PeerMode uint8

const (
	PeerAbsent PeerMode = iota
	PeerJoined
	PeerSplit
)

func peerMode(joined bool, address string) PeerMode {
	switch {
	case joined:
		return PeerJoined
	case address != "":
		return PeerSplit
	default:
		return PeerAbsent
	}
}
