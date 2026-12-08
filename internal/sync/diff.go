package sync

import (
	"cmp"

	"github.com/rodneyosodo/clacks/internal/record"
)

// Op is the sync decision for one (host, tag) series.
type Op int

const (
	Noop Op = iota
	Upload
	Download
)

// Decision is the diff result for one series.
type Decision struct {
	Op     Op
	Host   string
	Tag    string
	Local  *uint64 // max local idx when relevant
	Remote *uint64 // max remote idx when relevant
}

func cmpSeries(a, b record.Series) int {
	if c := cmp.Compare(a.Host, b.Host); c != 0 {
		return c
	}

	return cmp.Compare(a.Tag, b.Tag)
}

// Diff compares local and remote status for every known series.
//
//   - local ahead (or remote missing the series) -> Upload
//   - remote ahead (or local missing) -> Download
//   - equal -> Noop
//
// Both series lists are sorted, so a merge walk produces the decisions in
// order directly: no union map and no second sort.
func Diff(local, remote record.Status) []Decision {
	ls, rs := local.SortedSeries(), remote.SortedSeries()
	out := make([]Decision, 0, max(len(ls), len(rs)))
	i, j := 0, 0
	for i < len(ls) || j < len(rs) {
		switch {
		case j >= len(rs) || (i < len(ls) && cmpSeries(ls[i], rs[j]) < 0):
			s := ls[i]
			i++
			l, _ := local.MaxIdx(s.Host, s.Tag)
			out = append(out, Decision{Op: Upload, Host: s.Host, Tag: s.Tag, Local: &l})
		case i >= len(ls) || cmpSeries(rs[j], ls[i]) < 0:
			s := rs[j]
			j++
			r, _ := remote.MaxIdx(s.Host, s.Tag)
			out = append(out, Decision{Op: Download, Host: s.Host, Tag: s.Tag, Remote: &r})
		default: // same series in both
			s := ls[i]
			l, _ := local.MaxIdx(s.Host, s.Tag)
			r, _ := remote.MaxIdx(s.Host, s.Tag)
			i++
			j++
			switch {
			case l > r:
				out = append(out, Decision{Op: Upload, Host: s.Host, Tag: s.Tag, Local: &l, Remote: &r})
			case r > l:
				out = append(out, Decision{Op: Download, Host: s.Host, Tag: s.Tag, Local: &l, Remote: &r})
			default:
				out = append(out, Decision{Op: Noop, Host: s.Host, Tag: s.Tag, Local: &l, Remote: &r})
			}
		}
	}

	return out
}
