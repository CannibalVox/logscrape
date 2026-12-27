# logscrape

Logscrape was written to support [https://github.com/gorgprojector/](GorgProjector), a Project: Gorgon tool that draws data from log and report files.  It automatically detects files written to specified directories that match a specified format, and transforms the data into outbound events.

## Usage Example

```go
scraper, err := logscrape.NewScraper(time.Time{},
    logscrape.Report{
        logscrape.Pattern{
            Directory: filepath.Join(projectGorgonDir, "Reports"),
            Pattern: regexp.MustCompile(`^(?P<char>[^_]+)_(?P<server>[^_]+)_items_(?<timestamp>\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2}Z).json$`),
            Grouping: "{{char}}_{{server}}",
        },
        Processor: func(fileModified time.Time, file io.Reader) *LogEvent {
            var inventory *InventoryReport
            err := json.UnmarshalRead(file, inventory)
            if err != nil {
                return nil 
            }
            return &inventory
        },
    },
    logscrape.Stream{
        logscrape.Pattern{
            Directory: filepath.Join(projectGorgonDir, "ChatLogs"),
            Pattern: regexp.MustCompile(`^Chat-\d{2}-\d{2}-\d{2}.log$`),
        },
        Processor: func(fileModified time.Time, token string) *LogEvent {
            event := &StringDataEvent{Timestamp: fileModified, Data: token}
            return &event
        },
    },
)

for {
    select {
		case event, ok := <-scraper.Events():
			if !ok {
				return
			}

			fmt.Printf("[%v] %s\n", event.Timestamp(), event.String())
		case err, ok := <-scraper.Errors():
			if !ok {
				return
			}

			fmt.Printf("Err: %v\n", err)
    }
}
```

The first parameter to logscrape.NewScraper is a Time value that provides a minimum
 time for any detected log events.  You can set it to time.Now() to only receive new
 events written to the log files, a zero Time to receive all events that already 
 exist, or the end time for your last session to only receive events that have written
 since then.

## Report vs. Stream

A report is a file whose contents contain an entire self-contained event.  A Stream
 is a file that consists of (potentially) a new event on each line of text. Your 
 processors can return nil to indicate that the text they received contained no
 worthwhile events. This can be necessary especially for reports, since the Scraper
 may send a file that has not yet finished writing (and therefore does not contain
 valid structured data yet).

logscrape.Stream can optionally accept a bufio.SplitFunc to decide how to split a log 
 stream into lines to feed to your processor. If not provider, the Splitter is 
 bufio.SplitLines.  However, bufio.SplitFunc is always fed atEOF=false, so partial
 lines at the end of the file will never be passed along to your Processor.
