package logscrape

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSimplePattern(t *testing.T) {
	tempDir := t.TempDir()
	p := filepath.Join(tempDir, "test.txt")
	err := os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: tempDir,
		Pattern:   *regexp.MustCompile("^test.txt$"),
	}

	require.Equal(t, "test.txt", pattern.MatchToGrouping(p))
}

func TestSimplePatternEquivalent(t *testing.T) {
	tempDir := t.TempDir()
	err := os.Mkdir(filepath.Join(tempDir, "other"), 0644)
	require.NoError(t, err)

	p := filepath.Join(tempDir, "other/../test.txt")
	err = os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: tempDir,
		Pattern:   *regexp.MustCompile("^test.txt$"),
	}

	require.Equal(t, "test.txt", pattern.MatchToGrouping(p))
}

func TestSimplePatternWithGrouping(t *testing.T) {
	tempDir := t.TempDir()
	p := filepath.Join(tempDir, "test.txt")
	err := os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: tempDir,
		Pattern:   *regexp.MustCompile("^test.txt$"),
		Grouping:  "group",
	}

	require.Equal(t, "group", pattern.MatchToGrouping(p))
}

func TestDerivedGrouping(t *testing.T) {
	tempDir := t.TempDir()
	p := filepath.Join(tempDir, "data_other.txt")
	err := os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: tempDir,
		Pattern:   *regexp.MustCompile("^(?P<first>[^_]+)_(?P<second>[^_]+).txt$"),
		Grouping:  "{{first}}_{{second}}",
	}

	require.Equal(t, "data_other", pattern.MatchToGrouping(p))
}

func TestDifferentDirectory(t *testing.T) {
	tempDir1 := t.TempDir()
	tempDir2 := t.TempDir()

	p := filepath.Join(tempDir1, "test.txt")
	err := os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: tempDir2,
		Pattern:   *regexp.MustCompile("^test.txt$"),
	}

	require.Equal(t, "", pattern.MatchToGrouping(p))
}

func TestPatternDirNotExist(t *testing.T) {
	tempDir := t.TempDir()

	p := filepath.Join(tempDir, "test.txt")
	err := os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: filepath.Join(tempDir, "fake"),
		Pattern:   *regexp.MustCompile("^test.txt$"),
	}

	require.Equal(t, "", pattern.MatchToGrouping(p))
}

func TestFileNotExist(t *testing.T) {
	tempDir := t.TempDir()
	p := filepath.Join(tempDir, "fake", "test.txt")

	pattern := Pattern{
		Directory: tempDir,
		Pattern:   *regexp.MustCompile("^test.txt$"),
	}

	require.Equal(t, "", pattern.MatchToGrouping(p))
}

func TestMismatchPattern(t *testing.T) {
	tempDir := t.TempDir()
	p := filepath.Join(tempDir, "test.txt")
	err := os.WriteFile(p, []byte("Contents"), 0644)
	require.NoError(t, err)

	pattern := Pattern{
		Directory: tempDir,
		Pattern:   *regexp.MustCompile("^other.txt$"),
	}

	require.Equal(t, "", pattern.MatchToGrouping(p))
}
