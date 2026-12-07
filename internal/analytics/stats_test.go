package analytics

import (
	"testing"
	"time"
)

func TestStatsCutoffRangesDay(t *testing.T) {
	now := time.Date(2026, 12, 7, 15, 30, 0, 0, time.UTC)
	from := time.Date(2026, 12, 1, 10, 15, 0, 0, time.UTC)
	to := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)

	ranges := statsCutoffRanges(from, to, now, "toStartOfDay")

	wantMVFrom := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	wantBoundary := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	if !ranges.mvFrom.Equal(wantMVFrom) || ranges.mvFrom.Location() != time.UTC {
		t.Fatalf("mvFrom = %v, want %v UTC", ranges.mvFrom, wantMVFrom)
	}
	if !ranges.mvEnd.Equal(wantBoundary) || ranges.mvEnd.Location() != time.UTC {
		t.Fatalf("mvEnd = %v, want %v UTC", ranges.mvEnd, wantBoundary)
	}
	if !ranges.rawStart.Equal(wantBoundary) || ranges.rawStart.Location() != time.UTC {
		t.Fatalf("rawStart = %v, want %v UTC", ranges.rawStart, wantBoundary)
	}
	if len(ranges.rawSegments) != 2 {
		t.Fatalf("raw segments = %d, want 2", len(ranges.rawSegments))
	}
	wantHeadFrom := from
	wantHeadTo := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	if !ranges.rawSegments[0].from.Equal(wantHeadFrom) || !ranges.rawSegments[0].to.Equal(wantHeadTo) {
		t.Fatalf("head segment = %v..%v, want %v..%v", ranges.rawSegments[0].from, ranges.rawSegments[0].to, wantHeadFrom, wantHeadTo)
	}
	if !ranges.rawSegments[1].from.Equal(wantBoundary) || !ranges.rawSegments[1].to.Equal(to) {
		t.Fatalf("tail segment = %v..%v, want %v..%v", ranges.rawSegments[1].from, ranges.rawSegments[1].to, wantBoundary, to)
	}
}
