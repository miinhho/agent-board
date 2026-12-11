//go:build !linux

package bootstrapartifact

import (
	"context"
	"errors"
	"io"
)

func Enroll(context.Context, string, io.Writer) error {
	return errors.New("access enrollment requires Linux")
}
