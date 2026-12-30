package driver

import "strings"

// IsPattern reports whether name stands for more names than one. See [Match].
func IsPattern(name string) bool {
	return strings.Contains(name, "{")
}

// Match reports whether pattern stands for name.
//
// In a pattern, a part between slashes written {word} stands for any one part,
// and {word...} as the last part for one or more: "room/{id}/light" matches
// "room/3/light", and "room/{rest...}" matches that and "room/3". The words
// are for the reader. No word stands for a part that is empty, so none matches the
// beginning of "/room". A name with no such part matches itself only.
func Match(pattern, name string) bool {
	for {
		want, wantRest, wantMore := strings.Cut(pattern, "/")
		have, haveRest, haveMore := strings.Cut(name, "/")

		switch {
		case !strings.HasPrefix(want, "{"):
			if want != have {
				return false
			}
		case have == "":
			return false
		case !wantMore && strings.HasSuffix(want, "...}"):
			return true
		}
		if !wantMore || !haveMore {
			return wantMore == haveMore
		}
		pattern, name = wantRest, haveRest
	}
}
