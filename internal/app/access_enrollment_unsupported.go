//go:build !linux || !amd64

package app

func prepareAccessEnrollment(string) (accessEnrollmentInputs, error) {
	return accessEnrollmentInputs{}, errBootstrapSource
}
