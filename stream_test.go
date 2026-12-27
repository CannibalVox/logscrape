package logscrape

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type StreamEvent struct {
	EventTime time.Time
	Token     string
}

func (e StreamEvent) Timestamp() time.Time {
	return e.EventTime
}

func TestStreamNonMatchingDir(t *testing.T) {
	dirPath := t.TempDir()
	patternPath := t.TempDir()

	stream := &Stream[TestEvent]{
		Pattern: Pattern{
			Directory: patternPath,
			Pattern:   *regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) *TestEvent {
			return &TestEvent{EventTime: time.Now()}
		},
	}

	c := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Now(), c)
	require.NoError(t, errFromChannel(c))
	require.Len(t, events, 0)
}

func TestStreamNonMatchingFilename(t *testing.T) {
	dirPath := t.TempDir()

	stream := &Stream[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   *regexp.MustCompile("^other.txt$"),
		},
		Processor: func(fileModified time.Time, token string) *TestEvent {
			return &TestEvent{EventTime: time.Now()}
		},
	}

	c := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Now(), c)
	require.NoError(t, errFromChannel(c))
	require.Len(t, events, 0)
}

func TestStreamFileDoesNotExist(t *testing.T) {
	dirPath := t.TempDir()

	stream := &Stream[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   *regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) *TestEvent {
			return &TestEvent{EventTime: time.Now()}
		},
	}

	errChan := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), time.Now(), errChan)
	require.Error(t, errFromChannel(errChan))
	require.Len(t, events, 0)
}

func TestStreamNilFromProcessor(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()

	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA\n"), 0644)
	require.NoError(t, err)

	stream := &Stream[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   *regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) *TestEvent {
			require.Equal(t, "DATA", token)

			return nil
		},
	}

	errChan := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Len(t, events, 0)
}

func TestStreamDanglingLine(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()

	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	stream := &Stream[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   *regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) *TestEvent {
			return &TestEvent{EventTime: fileModified}
		},
	}

	errChan := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Len(t, events, 0)
}

func TestStreamSingleLine(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()

	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA\n"), 0644)
	require.NoError(t, err)

	stream := &Stream[TestEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   *regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) *TestEvent {
			require.Equal(t, "DATA", token)

			return &TestEvent{EventTime: fileModified}
		},
	}

	errChan := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Equal(t, []TestEvent{{EventTime: timestamp}}, events)
}

func TestStreamMultiEvent(t *testing.T) {
	dirPath := t.TempDir()
	timestamp := time.Now()

	err := os.WriteFile(filepath.Join(dirPath, "test.txt"), []byte("DATA\nSecond Line\nNot Delivered"), 0644)
	require.NoError(t, err)

	stream := &Stream[StreamEvent]{
		Pattern: Pattern{
			Directory: dirPath,
			Pattern:   *regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) *StreamEvent {
			return &StreamEvent{EventTime: fileModified, Token: token}
		},
	}

	errChan := make(chan error, 10)
	events := stream.ScrapeEvents(filepath.Join(dirPath, "test.txt"), timestamp, errChan)

	require.NoError(t, errFromChannel(errChan))
	require.Equal(t, []StreamEvent{{EventTime: timestamp, Token: "DATA"}, {EventTime: timestamp, Token: "Second Line"}}, events)
}
