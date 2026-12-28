package logscrape

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"time"
)

type fileData struct {
	absolutePath string
	progress     int64
}

type Stream[T Event] struct {
	Pattern
	Processor func(fileModified time.Time, token string) (*T, error)
	Splitter  bufio.SplitFunc

	fileDataByName map[string]*fileData
}

func (s *Stream[T]) SourceDirectory() string {
	return s.Pattern.Directory
}

func (s *Stream[T]) TimeHorizon() time.Time {
	return s.Pattern.TimeHorizon
}

func (s *Stream[T]) ScrapeEvents(filePath string, modified time.Time, errors chan<- error) []T {
	if s.fileDataByName == nil {
		s.fileDataByName = make(map[string]*fileData)
	}

	grouping := s.Pattern.MatchToGrouping(filePath)

	// We don't try to find the best file in the grouping for these, the events
	// that come out are assessed on a case by case basis
	if grouping == "" {
		return nil
	}

	thisFile, ok := s.fileDataByName[filePath]
	if !ok {
		thisFile = &fileData{absolutePath: filePath, progress: 0}
		s.fileDataByName[filePath] = thisFile
	}

	file, err := os.Open(filePath)
	if err != nil {
		errors <- fmt.Errorf("could not open stream file '%s': %w", filePath, err)
		return nil
	}
	defer tryClose(file, errors)

	_, err = file.Seek(thisFile.progress, 0)
	if err != nil {
		thisFile.progress = 0

		errors <- fmt.Errorf("progress seek failed for stream file '%s': %w", filePath, err)
		return nil
	}

	var retVal []T

	// We're going to split all text between the progress mark and EOF using the
	// user-provided bufio.SplitFunc or bufio.ScanLines if none was provided
	buffered := bufio.NewReader(file)
	splitter := s.Splitter
	if splitter == nil {
		splitter = bufio.ScanLines
	}

	// If we have lines greater than 2kb we have problems but we'll still grow to
	// accomodate them
	data := make([]byte, 2048)
	start := 0
	end := 0
	var lastReadErr error
	needMoreBuffer := true

	for {
		if needMoreBuffer {
			if lastReadErr != nil {
				if lastReadErr != io.EOF {
					errors <- fmt.Errorf("error reading file lines in stream file '%s': %w", filePath, err)
				}

				break
			}

			// Reset the data back at the start if we've advanced since the last time
			// we were here
			copy(data[:], data[start:end])
			end = end - start
			start = 0

			var read int
			read, lastReadErr = buffered.Read(data[end:])
			if read == 0 && lastReadErr == nil {
				oldData := data
				data = make([]byte, len(data)*2)
				copy(data, oldData)
			}

			if read == 0 {
				continue
			}

			end += read
			needMoreBuffer = false
		}

		advance, token, splitErr := splitter(data[start:end], false)
		if splitErr != nil && splitErr != bufio.ErrFinalToken {
			errors <- fmt.Errorf("stream splitter returned error: %w", splitErr)
			break
		}

		if advance == 0 || splitErr == bufio.ErrFinalToken {
			needMoreBuffer = true
		}

		if advance > 0 {
			// Advance the pointer past the data we just consumed
			thisFile.progress += int64(advance)
			start += advance

			event, err := s.Processor(modified, string(token))
			if err != nil {
				errors <- err
			} else if event != nil {
				actualEvent := *event

				// Reports will generally have an event timestamp that matches their
				// file modified time (more or less) but streams can have hundreds of
				// events spanning a range of time, so ignore any from before our
				// dedicated start time
				if actualEvent.Timestamp().After(s.Pattern.TimeHorizon) {
					retVal = append(retVal, actualEvent)
				}
			}
		}
	}

	return retVal
}
