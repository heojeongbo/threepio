package threepio_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDocs checks that what the documents show is there: that the Go in them is
// code that runs, that a method in a diagram exists, and that a link leads to what it
// says.
func TestDocs(t *testing.T) {
	read := func(t *testing.T, path string) string {
		text, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(text)
	}
	// Documents show a passage without the indentation it has in its file.
	flat := func(s string) string {
		return regexp.MustCompile(`(?m)^[ \t]+`).ReplaceAllString(s, "")
	}
	var code strings.Builder
	require.NoError(t, filepath.WalkDir(".", func(path string, _ fs.DirEntry, err error) error {
		if err == nil && filepath.Ext(path) == ".go" {
			code.WriteString(flat(read(t, path)))
		}
		return err
	}))
	docs, err := filepath.Glob("docs/*.md")
	require.NoError(t, err)
	require.NotEmpty(t, docs)

	var (
		block   = regexp.MustCompile("(?s)```(go|mermaid)\n(.*?)```")
		method  = regexp.MustCompile(`\b[A-Z]\w*\(`)
		link    = regexp.MustCompile(`\[([^\[\]]+)\]\(([^):#]*)(?:#([^)]*))?\)`) // not to another site
		heading = regexp.MustCompile(`(?m)^#+ (.*)$`)
		dropped = regexp.MustCompile(`[^\p{L}\p{N} _-]`)
	)
	// anchors are what GitHub calls the headings of a document in a link to one.
	anchors := func(t *testing.T, doc string) (names []string) {
		for _, h := range heading.FindAllStringSubmatch(read(t, doc), -1) {
			names = append(names, strings.ReplaceAll(dropped.ReplaceAllString(strings.ToLower(h[1]), ""), " ", "-"))
		}
		return names
	}
	for _, doc := range append(docs, "README.md", "examples/brokers/README.md") {
		t.Run(doc, func(t *testing.T) {
			text := read(t, doc)
			for _, b := range block.FindAllStringSubmatch(text, -1) {
				// A block of Go is a passage of a file, or several with "// ..." in between.
				parts := strings.Split(flat(b[2]), "// ...\n")
				if b[1] == "mermaid" {
					parts = method.FindAllString(b[2], -1)
				}
				for _, part := range parts {
					if !strings.Contains(code.String(), part) {
						t.Errorf("no file has this:\n%s", part)
					}
				}
			}
			for _, l := range link.FindAllStringSubmatch(text, -1) {
				says, path, anchor := strings.Trim(l[1], "`"), doc, l[3]
				if l[2] != "" {
					path = filepath.Join(filepath.Dir(doc), l[2])
				}
				if _, err := os.Stat(path); err != nil {
					t.Errorf("a link leads nowhere: %v", err)
					continue
				}
				if anchor != "" && !slices.Contains(anchors(t, path), anchor) {
					t.Errorf("%s has no heading for #%s", path, anchor)
				}
				// A link to code names what is there: a test, or a check of the suite.
				if filepath.Ext(path) == ".go" && !strings.Contains(path, says) && !strings.Contains(read(t, path), says) {
					t.Errorf("%s has no %s", path, says)
				}
			}
		})
	}
}
