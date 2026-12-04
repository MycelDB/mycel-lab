//go:build !linux && !darwin

package processowner

import "os"

const supportedPlatform = false

type nativeChild struct{}

func startNative(Config, []*os.File) (*nativeChild, error) { return nil, ErrUnsupportedPlatform }
func (*nativeChild) pid() int                              { return 0 }
func (*nativeChild) release()                              {}
func (*nativeChild) signal(Signal) error                   { return ErrUnsupportedPlatform }
func (*nativeChild) poll() (State, *Exit, error)           { return "", nil, ErrUnsupportedPlatform }
