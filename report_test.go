package logscrape

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type TestEvent struct {
	EventTime time.Time
}

func (e TestEvent) Timestamp() time.Time {
	return e.EventTime
}

func errFromChannel(c chan error) error {
	var err error
	select {
	case err = <-c:
	default:
	}

	return err
}

func TestReportNonMatchingDir(t *testing.T) {
	dirPath := t.TempDir()
	patternPath := t.TempDir()

	report := &Report[TestEvent]{
		Pattern: Pattern{
			Directory: patternPath,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			return &TestEvent{EventTime: time.Now()}, nil
		},
	}

	c := make(chan error, 10)
	events := report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Now(), c)
	require.NoError(t, errFromChannel(c))
	require.Len(t, events, 0)
}

func TestReportNonMatchingFilename(t *testing.T) {
	dirPath := t.TempDir()

	report := &Report[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   regexp.MustCompile("^other.txt$"),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			return &TestEvent{EventTime: time.Now()}, nil
		},
	}

	c := make(chan error, 10)
	events := report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Now(), c)
	require.NoError(t, errFromChannel(c))
	require.Len(t, events, 0)
}

func TestReportFileDoesNotExist(t *testing.T) {
	dirPath := t.TempDir()

	report := &Report[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			return &TestEvent{EventTime: time.Now()}, nil
		},
	}

	errChan := make(chan error, 10)
	events := report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Now(), errChan)
	require.Error(t, errFromChannel(errChan))
	require.Len(t, events, 0)
}

func TestReportNilFromProcessor(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()

	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	report := &Report[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, "DATA", string(data))

			return nil, nil
		},
	}

	errChan := make(chan error, 10)
	events := report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Len(t, events, 0)
}

func TestReportErrorFromProcessor(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()
	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	report := &Report[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, "DATA", string(data))

			return nil, fmt.Errorf("error")
		},
	}

	errChan := make(chan error, 10)
	events := report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.EqualError(t, errFromChannel(errChan), "error")
	require.Len(t, events, 0)
}

func TestReportSuccess(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()

	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	report := &Report[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, "DATA", string(data))

			return &TestEvent{EventTime: fileModified}, nil
		},
	}

	errChan := make(chan error, 10)
	events := report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Equal(t, []TestEvent{{EventTime: timestamp}}, events)

	events = report.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Time{}, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Len(t, events, 0)
}
