//go:build !amd64 || (!linux && !windows)

package app

// CheckManifest refuses without opening inputs on unqualified hosts.
func CheckManifest(string) string {
	return bootstrapFailureCategory(errBootstrapSource)
}
