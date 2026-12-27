package logscrape

import (
	"fmt"
	"io"
	"path/filepath"
	"runtime"
)

func tryClose(closer io.Closer, errors chan<- error) {
	err := closer.Close()
	if err != nil {
		errors <- fmt.Errorf("%s: could not close: %w", callerData(2), err)
	}
}

func callerData(skipFrames int) string {
	_, file, line, ok := runtime.Caller(skipFrames)
	if !ok {
		return "unknown"
	}

	return fmt.Sprintf("%s:%d", filepath.Base(file), line)
}
