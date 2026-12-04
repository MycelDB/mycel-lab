//go:build !linux && !darwin

package env

import (
	"context"
	"os"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
)

func reserveProcessPort(context.Context) (*processPort, error) {
	return nil, processowner.ErrUnsupportedPlatform
}

func ownedProcessFile(os.FileInfo) bool { return false }
