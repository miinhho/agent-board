//go:build !windows || !amd64

package app

// CheckManifest refuses without opening inputs on unqualified hosts.
func CheckManifest(string) string {
	return bootstrapFailureCategory(errBootstrapSource)
}
