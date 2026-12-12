package app

import "errors"

// The deployment owns resources from acquisition until serving has drained.
type buildResources struct {
	pending []func() error
}

func (r *buildResources) own(closeResource func() error) {
	r.pending = append(r.pending, closeResource)
}

func (r *buildResources) close() error {
	var err error
	for i := len(r.pending) - 1; i >= 0; i-- {
		err = errors.Join(err, r.pending[i]())
	}
	r.pending = nil
	return err
}
