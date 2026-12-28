package threepio_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDocs checks that what the documents show is there: that the Go in them is
// code that runs, that a method in a diagram exists, and that a link leads
// somewhere.
func TestDocs(t *testing.T) {
	// Documents show a passage without the indentation it has in its file.
	flat := func(s string) string {
		return regexp.MustCompile(`(?m)^[ \t]+`).ReplaceAllString(s, "")
	}
	var code strings.Builder
	require.NoError(t, filepath.WalkDir(".", func(path string, _ fs.DirEntry, err error) error {
		if err != nil || filepath.Ext(path) != ".go" {
			return err
		}
		src, err := os.ReadFile(path)
		code.WriteString(flat(string(src)))
		return err
	}))
	docs, err := filepath.Glob("docs/*.md")
	require.NoError(t, err)
	require.NotEmpty(t, docs)

	var (
		block  = regexp.MustCompile("(?s)```(go|mermaid)\n(.*?)```")
		method = regexp.MustCompile(`\b[A-Z]\w*\(`)
		link   = regexp.MustCompile(`\]\(([^):#]+)(#[^)]*)?\)`) // to a file here
	)
	for _, doc := range append(docs, "README.md") {
		t.Run(doc, func(t *testing.T) {
			text, err := os.ReadFile(doc)
			require.NoError(t, err)
			for _, b := range block.FindAllStringSubmatch(string(text), -1) {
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
			for _, l := range link.FindAllStringSubmatch(string(text), -1) {
				if _, err := os.Stat(filepath.Join(filepath.Dir(doc), l[1])); err != nil {
					t.Errorf("a link leads nowhere: %v", err)
				}
			}
		})
	}
}
