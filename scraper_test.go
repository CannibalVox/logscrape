package logscrape

import (
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func drainChannel[T any](c <-chan T, timeout time.Duration) []T {
	var output []T

	for {
		select {
		case v, ok := <-c:
			if !ok {
				return output
			}

			output = append(output, v)
		case <-time.After(timeout):
			return output
		}
	}
}

func TestScraperExistingReports(t *testing.T) {
	tmpDir := t.TempDir()

	err := os.WriteFile(filepath.Join(tmpDir, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	fileInfo, err := os.Stat(filepath.Join(tmpDir, "test.txt"))
	require.NoError(t, err)

	scraper, err := NewScraper(time.Time{}, &Report[TestEvent]{
		Pattern: Pattern{
			Directory: tmpDir,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			return &TestEvent{EventTime: fileModified}, nil
		},
	})
	require.NoError(t, err)

	err = scraper.Close()
	require.NoError(t, err)

	errs := drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events := drainChannel(scraper.Events(), time.Millisecond*50)
	require.Equal(t, []TestEvent{{EventTime: fileInfo.ModTime()}}, events)
}

func TestScraperExistingReportsExcluded(t *testing.T) {
	tmpDir := t.TempDir()

	err := os.WriteFile(filepath.Join(tmpDir, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	scraper, err := NewScraper(time.Now(), &Report[TestEvent]{
		Pattern: Pattern{
			Directory: tmpDir,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			return &TestEvent{EventTime: fileModified}, nil
		},
	})
	require.NoError(t, err)

	err = scraper.Close()
	require.NoError(t, err)

	errs := drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events := drainChannel(scraper.Events(), time.Millisecond*50)
	require.Empty(t, events)
}

func TestScraperLiveReports(t *testing.T) {
	tmpDir := t.TempDir()

	scraper, err := NewScraper(time.Time{}, &Report[TestEvent]{
		Pattern: Pattern{
			Directory: tmpDir,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, r io.Reader) (*TestEvent, error) {
			return &TestEvent{EventTime: fileModified}, nil
		},
	})
	require.NoError(t, err)

	err = os.WriteFile(filepath.Join(tmpDir, "test.txt"), []byte("DATA"), 0644)
	require.NoError(t, err)

	fileInfo, err := os.Stat(filepath.Join(tmpDir, "test.txt"))
	require.NoError(t, err)

	err = scraper.Close()
	require.NoError(t, err)

	errs := drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events := drainChannel(scraper.Events(), time.Millisecond*50)
	require.Equal(t, []TestEvent{{EventTime: fileInfo.ModTime()}}, events)
}

func TestScraperExistingStreams(t *testing.T) {
	tmpDir := t.TempDir()

	err := os.WriteFile(filepath.Join(tmpDir, "test.txt"), []byte("DATA\nSecond Value\n"), 0644)
	require.NoError(t, err)

	fileInfo, err := os.Stat(filepath.Join(tmpDir, "test.txt"))
	require.NoError(t, err)

	scraper, err := NewScraper(time.Time{}, &Stream[StreamEvent]{
		Pattern: Pattern{
			Directory: tmpDir,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) (*StreamEvent, error) {
			return &StreamEvent{EventTime: fileModified, Token: token}, nil
		},
	})
	require.NoError(t, err)

	err = scraper.Close()
	require.NoError(t, err)

	errs := drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events := drainChannel(scraper.Events(), time.Millisecond*50)
	require.Equal(t, []StreamEvent{{EventTime: fileInfo.ModTime(), Token: "DATA"}, {EventTime: fileInfo.ModTime(), Token: "Second Value"}}, events)
}

func TestScraperExistingStreamsExcluded(t *testing.T) {
	tmpDir := t.TempDir()

	err := os.WriteFile(filepath.Join(tmpDir, "test.txt"), []byte("DATA\nSecond Value\n"), 0644)
	require.NoError(t, err)

	scraper, err := NewScraper(time.Now(), &Stream[StreamEvent]{
		Pattern: Pattern{
			Directory: tmpDir,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) (*StreamEvent, error) {
			return &StreamEvent{EventTime: fileModified, Token: token}, nil
		},
	})
	require.NoError(t, err)

	err = scraper.Close()
	require.NoError(t, err)

	errs := drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events := drainChannel(scraper.Events(), time.Millisecond*50)
	require.Empty(t, events)
}

func TestScraperLiveStreams(t *testing.T) {
	tmpDir := t.TempDir()

	err := os.WriteFile(filepath.Join(tmpDir, "test.txt"), []byte("DATA\nSecond Value\n"), 0644)
	require.NoError(t, err)

	fileInfo, err := os.Stat(filepath.Join(tmpDir, "test.txt"))
	require.NoError(t, err)

	scraper, err := NewScraper(time.Time{}, &Stream[StreamEvent]{
		Pattern: Pattern{
			Directory: tmpDir,
			Pattern:   regexp.MustCompile("."),
		},
		Processor: func(fileModified time.Time, token string) (*StreamEvent, error) {
			return &StreamEvent{EventTime: fileModified, Token: token}, nil
		},
	})
	require.NoError(t, err)

	errs := drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events := drainChannel(scraper.Events(), time.Millisecond*50)
	require.Equal(t, []StreamEvent{{EventTime: fileInfo.ModTime(), Token: "DATA"}, {EventTime: fileInfo.ModTime(), Token: "Second Value"}}, events)

	file, err := os.OpenFile(filepath.Join(tmpDir, "test.txt"), os.O_APPEND|os.O_WRONLY, 0644)
	require.NoError(t, err)

	_, err = file.WriteString("Third\n")
	require.NoError(t, err)

	err = file.Close()
	require.NoError(t, err)

	fileInfo, err = os.Stat(filepath.Join(tmpDir, "test.txt"))
	require.NoError(t, err)

	errs = drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events = drainChannel(scraper.Events(), time.Millisecond*50)
	require.Equal(t, []StreamEvent{{EventTime: fileInfo.ModTime(), Token: "Third"}}, events)

	err = scraper.Close()
	require.NoError(t, err)

	errs = drainChannel(scraper.Errors(), time.Millisecond*50)
	require.Empty(t, errs)

	events = drainChannel(scraper.Events(), time.Millisecond*50)
	require.Empty(t, events)
}
