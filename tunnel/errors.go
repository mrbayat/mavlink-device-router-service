package tunnel

import (
	"errors"
	"io"
)

var (
	// ErrUnsupportedVersion is a version other than 1.
	ErrUnsupportedVersion = errors.New("tunnel: unsupported version")
	// ErrLimitExceeded is a payload longer than the total or type cap.
	ErrLimitExceeded = errors.New("tunnel: limit exceeded")
	// ErrInvalidFrame is a structurally invalid Tunnel message.
	ErrInvalidFrame = errors.New("tunnel: invalid frame")
)

func sticky(err error) bool {
	return err != nil && !errors.Is(err, io.EOF)
}
