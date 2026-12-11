//go:build !linux || !amd64

package bootstrapartifact

import (
	"io"
	"os"
)

func openArtifact(*os.File) (*os.File, error) { return nil, ErrStorage }

func publishArtifact(*os.File, func(io.Writer) error) error { return ErrStorage }
