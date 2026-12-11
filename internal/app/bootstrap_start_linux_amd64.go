package app

import (
	"io"

	"golang.org/x/sys/unix"
)

func prepareManifestLaunch(path string) (manifestLaunch, error) {
	var enrollment linuxMountedEnrollment
	ready, err := prepareLinuxMountedManifest(path, &enrollment)
	if err != nil {
		return manifestLaunch{}, err
	}
	uid := uint32(unix.Getuid())
	return manifestLaunch{ready: ready, holdState: func(role Role, database string) (io.Closer, error) {
		var pin *linuxDirectoryPin
		switch role {
		case bootstrapAccessRole:
			pin = enrollment.AccessState
		case Inbox:
			pin = enrollment.InboxState
		case Workspace:
			pin = enrollment.WorkspaceState
		case Execution:
			pin = enrollment.ExecutionState
		case Gateway:
			pin = enrollment.GatewayState
		}
		if pin == nil || !pin.matchesDatabase(database) {
			return nil, errBootstrapCustody
		}
		return openLinuxSQLiteNamespace(*pin, uid)
	}}, nil
}
