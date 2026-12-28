package logscrape

import (
	"fmt"
	"io"
	"os"
	"time"
)

type Report[T Event] struct {
	Pattern
	Processor func(fileModified time.Time, reader io.Reader) (*T, error)

	mostRecentFile map[string]time.Time
}

func (r *Report[T]) SourceDirectory() string {
	return r.Pattern.Directory
}

func (r *Report[T]) TimeHorizon() time.Time {
	return r.Pattern.TimeHorizon
}

func (r *Report[T]) ScrapeEvents(filePath string, modified time.Time, errors chan<- error) []T {
	if r.mostRecentFile == nil {
		r.mostRecentFile = make(map[string]time.Time)
	}

	grouping := r.Pattern.MatchToGrouping(filePath)
	if grouping == "" {
		return nil
	}

	lastUpdated, ok := r.mostRecentFile[grouping]
	if ok && !lastUpdated.Before(modified) {
		return nil
	}

	file, err := os.Open(filePath)
	if err != nil {
		errors <- fmt.Errorf("could not open report file '%s': %w", filePath, err)
		return nil
	}
	defer tryClose(file, errors)

	val, err := r.Processor(modified, file)
	r.mostRecentFile[grouping] = modified
	if err != nil {
		errors <- err
	} else if val != nil {
		return []T{*val}
	}

	return nil
}
