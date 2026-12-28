package logscrape

import (
	"time"
)

type Source[T Event] interface {
	ScrapeEvents(filePath string, modified time.Time, errors chan<- error) []T
	SourceDirectory() string
	TimeHorizon() time.Time
}
