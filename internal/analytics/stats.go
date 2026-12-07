package analytics

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	statsTimeout       = 3 * time.Second
	shortStatsRange    = 24 * time.Hour
	exactStatsRange    = 7 * 24 * time.Hour
	aggregateCutoffAge = 24 * time.Hour
)

// ErrStatsUnavailable marks failures while reading click statistics.
var ErrStatsUnavailable = errors.New("analytics: stats unavailable")

// Stats contains aggregated click statistics for a link.
type Stats struct {
	TotalClicks    uint64
	UniqueVisitors uint64
	Series         []SeriesPoint
	TopReferers    []RefererStat
	Devices        map[string]uint64
	Approximate    bool
}

// SeriesPoint is one time bucket of click statistics.
type SeriesPoint struct {
	TS             time.Time
	Clicks         uint64
	UniqueVisitors uint64
}

// RefererStat is a referer and its click count.
type RefererStat struct {
	Referer string
	Clicks  uint64
}

type statsSegment struct {
	from time.Time
	to   time.Time
}

type statsRanges struct {
	mvFrom      time.Time
	mvEnd       time.Time
	rawStart    time.Time
	rawSegments []statsSegment
}

// Stats returns click statistics for code in the inclusive [from, to] range.
func (r *Repo) Stats(ctx context.Context, code string, from, to time.Time, group string) (Stats, error) {
	bucket, err := statsBucket(group)
	if err != nil {
		return Stats{}, err
	}
	if r.conn == nil {
		return Stats{}, fmt.Errorf("%w: connection is nil", ErrStatsUnavailable)
	}

	statsCtx, cancel := context.WithTimeout(ctx, statsTimeout)
	defer cancel()

	from = from.UTC()
	to = to.UTC()
	rangeDuration := to.Sub(from)
	approximate := rangeDuration > exactStatsRange

	var ranges statsRanges
	if rangeDuration > shortStatsRange {
		ranges = statsCutoffRanges(from, to, time.Now().UTC(), bucket)
	}

	var (
		series   []SeriesPoint
		unique   uint64
		referers []RefererStat
		devices  map[string]uint64
	)

	eg, groupCtx := errgroup.WithContext(statsCtx)
	eg.Go(func() error {
		var queryErr error
		series, queryErr = r.seriesForRange(groupCtx, code, from, to, rangeDuration, bucket, ranges)
		return queryErr
	})
	eg.Go(func() error {
		var queryErr error
		unique, queryErr = r.uniqueVisitors(groupCtx, code, from, to, rangeDuration, ranges)
		return queryErr
	})
	eg.Go(func() error {
		var queryErr error
		referers, queryErr = r.topReferers(groupCtx, code, from, to)
		return queryErr
	})
	eg.Go(func() error {
		var queryErr error
		devices, queryErr = r.deviceStats(groupCtx, code, from, to)
		return queryErr
	})
	if err := eg.Wait(); err != nil {
		return Stats{}, fmt.Errorf("%w: %w", ErrStatsUnavailable, err)
	}

	var total uint64
	for _, point := range series {
		total += point.Clicks
	}

	return Stats{
		TotalClicks:    total,
		UniqueVisitors: unique,
		Series:         series,
		TopReferers:    referers,
		Devices:        devices,
		Approximate:    approximate,
	}, nil
}

func (r *Repo) seriesForRange(ctx context.Context, code string, from, to time.Time, rangeDuration time.Duration, bucket string, ranges statsRanges) ([]SeriesPoint, error) {
	if rangeDuration <= shortStatsRange {
		return r.rawSeries(ctx, code, from, to, bucket)
	}

	aggregated, err := r.aggregatedSeries(ctx, code, ranges, bucket)
	if err != nil {
		return nil, err
	}
	parts := [][]SeriesPoint{aggregated}
	for _, segment := range ranges.rawSegments {
		raw, rawErr := r.rawSeries(ctx, code, segment.from, segment.to, bucket)
		if rawErr != nil {
			return nil, rawErr
		}
		parts = append(parts, raw)
	}
	return mergeSeries(parts...), nil
}

func (r *Repo) topReferers(ctx context.Context, code string, from, to time.Time) ([]RefererStat, error) {
	query := `
		SELECT referer, count() AS c
		FROM clicks FINAL
		WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?
		GROUP BY referer
		ORDER BY c DESC, referer ASC
		LIMIT 5`
	rows, err := r.conn.Query(ctx, query, code, from, to)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	referers := make([]RefererStat, 0, 5)
	for rows.Next() {
		var referer string
		var clicks uint64
		if err := rows.Scan(&referer, &clicks); err != nil {
			return nil, err
		}
		if referer == "" {
			referer = "(direct)"
		}
		referers = append(referers, RefererStat{Referer: referer, Clicks: clicks})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	sort.Slice(referers, func(i, j int) bool {
		if referers[i].Clicks == referers[j].Clicks {
			return referers[i].Referer < referers[j].Referer
		}
		return referers[i].Clicks > referers[j].Clicks
	})
	return referers, nil
}

func (r *Repo) deviceStats(ctx context.Context, code string, from, to time.Time) (map[string]uint64, error) {
	devices := map[string]uint64{
		"mobile":  0,
		"desktop": 0,
		"tablet":  0,
		"other":   0,
	}
	query := `
		SELECT device, count() AS c
		FROM clicks FINAL
		WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?
		GROUP BY device`
	rows, err := r.conn.Query(ctx, query, code, from, to)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	for rows.Next() {
		var device string
		var clicks uint64
		if err := rows.Scan(&device, &clicks); err != nil {
			return nil, err
		}
		switch device {
		case "mobile", "desktop", "tablet", "other":
			devices[device] += clicks
		default:
			devices["other"] += clicks
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return devices, nil
}

func statsBucket(group string) (string, error) {
	switch group {
	case "hour":
		return "toStartOfHour", nil
	case "day":
		return "toStartOfDay", nil
	default:
		return "", fmt.Errorf("%w: invalid group %q", ErrStatsUnavailable, group)
	}
}

func statsCutoffRanges(from, to, now time.Time, bucket string) statsRanges {
	duration := time.Hour
	if bucket == "toStartOfDay" {
		duration = 24 * time.Hour
	}

	cutoff := now.Truncate(time.Hour).Add(-aggregateCutoffAge)
	boundary := cutoff.Truncate(duration)
	firstFull := ceilToBucket(from, duration)
	lastFullEnd := to.Truncate(duration)

	if !from.Before(boundary) {
		return statsRanges{
			rawStart:    from,
			rawSegments: []statsSegment{{from: from, to: to}},
		}
	}

	ranges := statsRanges{
		mvFrom:   firstFull,
		mvEnd:    boundary,
		rawStart: boundary,
	}
	if lastFullEnd.Before(ranges.mvEnd) {
		ranges.mvEnd = lastFullEnd
	}

	if from.Before(firstFull) {
		headEnd := firstFull
		if to.Before(headEnd) {
			headEnd = to
		}
		if from.Before(headEnd) {
			ranges.rawSegments = append(ranges.rawSegments, statsSegment{from: from, to: headEnd})
		}
	}

	if to.Before(boundary) {
		if lastFullEnd.Before(to) {
			ranges.rawSegments = append(ranges.rawSegments, statsSegment{from: lastFullEnd, to: to})
		}
	} else {
		ranges.rawSegments = append(ranges.rawSegments, statsSegment{from: boundary, to: to})
	}

	return ranges
}

func ceilToBucket(t time.Time, duration time.Duration) time.Time {
	truncated := t.Truncate(duration)
	if truncated.Equal(t) {
		return t
	}
	return truncated.Add(duration)
}

func (r *Repo) rawSeries(ctx context.Context, code string, from, to time.Time, bucket string) ([]SeriesPoint, error) {
	if from.After(to) {
		return make([]SeriesPoint, 0), nil
	}

	query := fmt.Sprintf(`
		SELECT %s(clicked_at) AS ts, count() AS clicks, uniqExact(ip_hash) AS uniques
		FROM clicks FINAL
		WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?
		GROUP BY ts
		ORDER BY ts`, bucket)
	return r.scanSeries(ctx, query, code, from, to)
}

func (r *Repo) aggregatedSeries(ctx context.Context, code string, ranges statsRanges, bucket string) ([]SeriesPoint, error) {
	if !ranges.mvFrom.Before(ranges.mvEnd) {
		return make([]SeriesPoint, 0), nil
	}

	ts := "hour"
	if bucket == "toStartOfDay" {
		ts = "toStartOfDay(hour)"
	}
	query := fmt.Sprintf(`
		SELECT %s AS ts, sum(clicks) AS clicks, uniqMerge(unique_state) AS uniques
		FROM clicks_hourly
		WHERE link_code = ? AND hour >= ? AND hour < ?
		GROUP BY ts
		ORDER BY ts`, ts)
	return r.scanSeries(ctx, query, code, ranges.mvFrom, ranges.mvEnd)
}

func (r *Repo) scanSeries(ctx context.Context, query string, args ...any) ([]SeriesPoint, error) {
	rows, err := r.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	series := make([]SeriesPoint, 0)
	for rows.Next() {
		var ts time.Time
		var clicks, uniques uint64
		if err := rows.Scan(&ts, &clicks, &uniques); err != nil {
			return nil, err
		}
		series = append(series, SeriesPoint{
			TS:             ts.UTC(),
			Clicks:         clicks,
			UniqueVisitors: uniques,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return series, nil
}

func (r *Repo) uniqueVisitors(ctx context.Context, code string, from, to time.Time, rangeDuration time.Duration, ranges statsRanges) (uint64, error) {
	if rangeDuration <= exactStatsRange {
		query := `
			SELECT uniqExact(ip_hash)
			FROM clicks FINAL
			WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?`
		return r.scanUnique(ctx, query, code, from, to)
	}

	mv := ranges.mvFrom.Before(ranges.mvEnd)
	if mv && len(ranges.rawSegments) == 0 {
		query := `
			SELECT uniqMerge(unique_state)
			FROM clicks_hourly
			WHERE link_code = ? AND hour >= ? AND hour < ?`
		return r.scanUnique(ctx, query, code, ranges.mvFrom, ranges.mvEnd)
	}
	if !mv && len(ranges.rawSegments) == 1 &&
		ranges.rawSegments[0].from.Equal(from) &&
		ranges.rawSegments[0].to.Equal(to) {
		query := `
			SELECT uniqExact(ip_hash)
			FROM clicks FINAL
			WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?`
		return r.scanUnique(ctx, query, code, from, to)
	}

	parts := make([]string, 0, len(ranges.rawSegments)+1)
	args := make([]any, 0, (len(ranges.rawSegments)+1)*3)
	if mv {
		parts = append(parts, `
			SELECT uniqMergeState(unique_state) AS s
			FROM clicks_hourly
			WHERE link_code = ? AND hour >= ? AND hour < ?`)
		args = append(args, code, ranges.mvFrom, ranges.mvEnd)
	}
	for _, segment := range ranges.rawSegments {
		parts = append(parts, `
			SELECT uniqState(ip_hash) AS s
			FROM clicks FINAL
			WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?`)
		args = append(args, code, segment.from, segment.to)
	}
	if len(parts) == 0 {
		return 0, nil
	}

	query := "SELECT uniqMerge(s) FROM (" + strings.Join(parts, "\nUNION ALL\n") + ")"
	return r.scanUnique(ctx, query, args...)
}

func (r *Repo) scanUnique(ctx context.Context, query string, args ...any) (uint64, error) {
	var unique uint64
	if err := r.conn.QueryRow(ctx, query, args...).Scan(&unique); err != nil {
		return 0, err
	}
	return unique, nil
}

func mergeSeries(parts ...[]SeriesPoint) []SeriesPoint {
	byTS := make(map[time.Time]SeriesPoint)
	for _, part := range parts {
		for _, point := range part {
			point.TS = point.TS.UTC()
			existing, ok := byTS[point.TS]
			if !ok {
				existing = SeriesPoint{TS: point.TS}
			}
			existing.Clicks += point.Clicks
			existing.UniqueVisitors += point.UniqueVisitors
			byTS[point.TS] = existing
		}
	}

	series := make([]SeriesPoint, 0, len(byTS))
	for _, point := range byTS {
		series = append(series, point)
	}
	sort.Slice(series, func(i, j int) bool {
		return series[i].TS.Before(series[j].TS)
	})
	return series
}
