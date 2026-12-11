//go:build !linux || !amd64

package app

func prepareManifestLaunch(string) (manifestLaunch, error) {
	return manifestLaunch{}, errBootstrapSource
}
