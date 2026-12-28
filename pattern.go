package logscrape

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type Pattern struct {
	Directory   string
	Pattern     *regexp.Regexp
	Grouping    string
	TimeHorizon time.Time
}

func (p Pattern) MatchToGrouping(path string) string {
	// Base directory must match
	if !areSameAbsolute(filepath.Dir(path), p.Directory) {
		return ""
	}

	// File name must match
	matches := p.Pattern.FindStringSubmatch(filepath.Base(path))
	if matches == nil {
		return ""
	}

	if p.Grouping == "" {
		return matches[0]
	}

	groups := p.Pattern.SubexpNames()
	nameCount := len(groups) - 1

	if nameCount < 1 {
		return p.Grouping
	}

	replacerPairs := make([]string, 0, nameCount*2)
	for i := 1; i < len(groups); i++ {
		name := fmt.Sprintf("{{%s}}", groups[i])
		value := ""

		if len(matches) > i {
			value = matches[i]
		}

		replacerPairs = append(replacerPairs, name, value)
	}

	replacer := strings.NewReplacer(replacerPairs...)
	return replacer.Replace(p.Grouping)
}

func areSameAbsolute(left, right string) bool {
	leftFile, err := os.Stat(left)
	if err != nil {
		return false
	}

	rightFile, err := os.Stat(right)
	if err != nil {
		return false
	}

	return os.SameFile(leftFile, rightFile)
}
