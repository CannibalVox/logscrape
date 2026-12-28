package logscrape

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"time"

	"github.com/fsnotify/fsnotify"
)

type Scraper[T Event] struct {
	watcher  *fsnotify.Watcher
	events   chan T
	errors   chan error
	complete chan struct{}

	sources []Source[T]
}

// NewScraper creates an underlying file watcher and launched a goroutine and work group
// to respond to file watcher events.  The resulting events and errors are queued to
// the scraper's events and errors channels.
func NewScraper[T Event](sources ...Source[T]) (*Scraper[T], error) {
	directories := uniqueDirectories(sources)

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	for _, directory := range directories {
		watcher.Add(directory)
	}

	scraper := &Scraper[T]{
		watcher:  watcher,
		events:   make(chan T, 4*runtime.NumCPU()),
		errors:   make(chan error, 4*runtime.NumCPU()),
		complete: make(chan struct{}, 1),

		sources: sources,
	}

	go scraper.doScrape(directories)

	return scraper, nil
}

// Close closes the underlying file watcher for this scraper.  That will result
// in the goroutine responding to file watcher events to quit out and close the
// internal work queue that is processed by this scraper's work group, resulting
// in the work group's goroutines ending when they are finished with the already-queued
// tasks.  When that happend, the work group will be finished and this method will
// end, closing the outbound event and error channels, after which this method will
// return.  This method will block while waiting for the work group to finish its
// current work.
func (s *Scraper[T]) Close() error {
	err := s.watcher.Close()
	if err != nil {
		return err
	}

	<-s.complete

	close(s.events)
	close(s.errors)

	return nil
}

func (s *Scraper[T]) Events() <-chan T {
	return s.events
}

func (s *Scraper[T]) Errors() <-chan error {
	return s.errors
}

// doScrape is the goroutine that manages this scraper's work. it runs initialScrape
// and then hangs on eventLoop until the underlying watcher is shut down.
func (s *Scraper[T]) doScrape(directories []string) {
	s.initialScrape(directories)

	s.eventLoop()

	s.complete <- struct{}{}
}

// initialScrape accepts a slice of unique directories watched by this scraper's
// sources.  For each directory, it passes off all files within to the internal work
// queue
func (s *Scraper[T]) initialScrape(directories []string) {
	type dirFile struct {
		fullPath string
		modified time.Time
	}

	var allFiles []dirFile
	for _, directory := range directories {
		dirEntries, err := os.ReadDir(directory)
		if err != nil {
			s.errors <- fmt.Errorf("could not read entries for directory '%s': %w", directory, err)
			continue
		}

		for _, entry := range dirEntries {
			if entry.IsDir() {
				continue
			}

			fullPath := filepath.Join(directory, entry.Name())
			info, err := entry.Info()
			var modified time.Time
			if err != nil {
				s.errors <- fmt.Errorf("could not read modified time for file '%s': %w", fullPath, err)
			} else {
				modified = info.ModTime()
			}

			allFiles = append(allFiles, dirFile{fullPath: fullPath, modified: modified})
		}
	}

	slices.SortFunc(allFiles, func(left dirFile, right dirFile) int {
		return cmp.Compare(right.modified.UnixNano(), left.modified.UnixNano())
	})

	for _, file := range allFiles {
		s.scrapeEvents(file.fullPath)
	}
}

// eventLoop watches all events triggered by this scraper's underlying file watcher.
// for file write events, it passes the file name off to the internal work queue
func (s *Scraper[T]) eventLoop() {
	for {
		select {
		case event, ok := <-s.watcher.Events:
			if !ok {
				return
			}

			if event.Has(fsnotify.Write) {
				s.scrapeEvents(event.Name)
			}
		case err, ok := <-s.watcher.Errors:
			if !ok {
				return
			}

			s.errors <- err
		}
	}
}

// scrapeEvents receives a file path- for any Source that matches the file, it pulls
// events from the source and passes them to the outbound event channel.  File changes
// and events that occur before the provided start time for this scraper are ignored.
func (s *Scraper[T]) scrapeEvents(relPath string) {
	absPath, err := filepath.Abs(relPath)
	if err != nil {
		s.errors <- fmt.Errorf("failed to find absolute path from '%s': %w", relPath, err)
		return
	}

	fileInfo, err := os.Stat(absPath)
	if err != nil {
		s.errors <- fmt.Errorf("failed to stat event path '%s': %w", absPath, err)
		return
	}

	if fileInfo.IsDir() {
		return
	}

	for _, source := range s.sources {
		// Ignore any file changes that are before the dedicated start time
		if !fileInfo.ModTime().After(source.TimeHorizon()) {
			return
		}

		events := source.ScrapeEvents(absPath, fileInfo.ModTime(), s.errors)
		for _, event := range events {
			s.events <- event
		}
	}
}

func uniqueDirectories[T Event](sources []Source[T]) []string {
	directorySet := make(map[string]struct{})
	for _, source := range sources {
		directorySet[source.SourceDirectory()] = struct{}{}
	}

	directories := make([]string, 0, len(directorySet))
	for directory := range directorySet {
		directories = append(directories, directory)
	}

	return directories
}
