//go:build integration

package analytics

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/vovkqw/shortlink-analytics/internal/events"
)

func deleteStatsCode(t *testing.T, conn clickhouse.Conn, code string) {
	t.Helper()

	deleteTestCode(t, conn, code)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := conn.Exec(ctx,
		"ALTER TABLE clicks_hourly DELETE WHERE link_code = ? SETTINGS mutations_sync = 2",
		code,
	); err != nil {
		t.Errorf("cleanup: delete hourly code %q: %v", code, err)
	}
}

func statsEvent(code string, at time.Time, ip string) events.ClickEvent {
	return statsEventWithRefererDevice(code, at, ip, "https://example.com/fixture", "desktop")
}

func statsEventWithRefererDevice(code string, at time.Time, ip, referer, device string) events.ClickEvent {
	return events.ClickEvent{
		SchemaVersion: events.SchemaVersion,
		EventID:       uuid.New(),
		Code:          code,
		ClickedAt:     at,
		IPHash:        ip,
		UserAgent:     "test-agent",
		Referer:       referer,
		Device:        device,
	}
}

func TestStats(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("statsfixture")
	base := time.Now().UTC().Truncate(24 * time.Hour)

	t.Cleanup(func() {
		deleteStatsCode(t, conn, code)
	})

	specs := []struct {
		hour int
		ips  []string
	}{
		{hour: 10, ips: []string{"a", "a", "b"}},
		{hour: 11, ips: []string{"a", "c", "d", "c"}},
		{hour: 12, ips: []string{"a", "b", "e"}},
	}

	var evs []events.ClickEvent
	for _, spec := range specs {
		for i, ip := range spec.ips {
			evs = append(evs, events.ClickEvent{
				SchemaVersion: events.SchemaVersion,
				EventID:       uuid.New(),
				Code:          code,
				ClickedAt:     base.Add(time.Duration(spec.hour)*time.Hour + time.Duration(i)*time.Millisecond),
				IPHash:        ip,
				UserAgent:     "test-agent",
				Referer:       "https://example.com/fixture",
				Device:        "desktop",
			})
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}

	from := base.Add(10 * time.Hour)
	to := base.Add(13 * time.Hour)

	hour, err := repo.Stats(ctx, code, from, to, "hour")
	if err != nil {
		t.Fatalf("Stats(hour) error = %v", err)
	}
	if hour.TotalClicks != 10 {
		t.Fatalf("hour total_clicks = %d, want 10", hour.TotalClicks)
	}
	if hour.Approximate {
		t.Fatal("hour Approximate = true, want false")
	}
	if hour.UniqueVisitors != 5 {
		t.Fatalf("hour unique_visitors = %d, want 5", hour.UniqueVisitors)
	}
	if len(hour.Series) != 3 {
		t.Fatalf("hour series len = %d, want 3", len(hour.Series))
	}
	wantUniques := []uint64{2, 3, 3}
	for i, point := range hour.Series {
		if point.UniqueVisitors != wantUniques[i] {
			t.Fatalf("hour series[%d] unique = %d, want %d", i, point.UniqueVisitors, wantUniques[i])
		}
		if point.TS.Location() != time.UTC {
			t.Fatalf("hour series[%d] timestamp location = %v, want UTC", i, point.TS.Location())
		}
	}
	var seriesClicks uint64
	for _, point := range hour.Series {
		seriesClicks += point.Clicks
	}
	if seriesClicks != hour.TotalClicks {
		t.Fatalf("series clicks sum = %d, total_clicks = %d", seriesClicks, hour.TotalClicks)
	}

	day, err := repo.Stats(ctx, code, from, to, "day")
	if err != nil {
		t.Fatalf("Stats(day) error = %v", err)
	}
	if day.TotalClicks != 10 || day.UniqueVisitors != 5 {
		t.Fatalf("day stats = %d clicks / %d unique, want 10/5", day.TotalClicks, day.UniqueVisitors)
	}
	if len(day.Series) != 1 {
		t.Fatalf("day series len = %d, want 1", len(day.Series))
	}
	if day.Series[0].Clicks != 10 || day.Series[0].UniqueVisitors != 5 {
		t.Fatalf("day series point = %+v, want 10 clicks / 5 unique", day.Series[0])
	}

	empty, err := repo.Stats(ctx, code, base.Add(24*time.Hour), base.Add(25*time.Hour), "hour")
	if err != nil {
		t.Fatalf("Stats(empty) error = %v", err)
	}
	if empty.TotalClicks != 0 || empty.UniqueVisitors != 0 {
		t.Fatalf("empty stats = %d clicks / %d unique, want 0/0", empty.TotalClicks, empty.UniqueVisitors)
	}
	if empty.Series == nil || len(empty.Series) != 0 {
		t.Fatalf("empty series = %#v, want non-nil empty", empty.Series)
	}
}

func TestStatsMergedSources(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("mergedfixture")
	now := time.Now().UTC()
	oldHour := now.Add(-30 * time.Hour).Truncate(time.Hour)
	recentHour := now.Add(-12 * time.Hour).Truncate(time.Hour)

	t.Cleanup(func() {
		deleteStatsCode(t, conn, code)
	})

	evs := []events.ClickEvent{
		statsEvent(code, oldHour, "a"),
		statsEvent(code, oldHour.Add(time.Millisecond), "a"),
		statsEvent(code, oldHour.Add(2*time.Millisecond), "b"),
		statsEvent(code, recentHour, "a"),
		statsEvent(code, recentHour.Add(time.Millisecond), "c"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}

	from := now.Add(-36 * time.Hour)
	to := now.Add(-time.Hour)
	stats, err := repo.Stats(ctx, code, from, to, "hour")
	if err != nil {
		t.Fatalf("Stats() error = %v", err)
	}
	if stats.TotalClicks != 5 {
		t.Fatalf("total_clicks = %d, want 5", stats.TotalClicks)
	}
	if stats.UniqueVisitors != 3 {
		t.Fatalf("unique_visitors = %d, want 3", stats.UniqueVisitors)
	}
	if stats.Approximate {
		t.Fatal("Approximate = true, want false")
	}
	if len(stats.Series) != 2 {
		t.Fatalf("series len = %d, want 2", len(stats.Series))
	}
	var seriesClicks uint64
	for _, point := range stats.Series {
		seriesClicks += point.Clicks
	}
	if seriesClicks != stats.TotalClicks {
		t.Fatalf("series clicks sum = %d, total_clicks = %d", seriesClicks, stats.TotalClicks)
	}

	var mvClicks uint64
	if err := conn.QueryRow(ctx,
		"SELECT sum(clicks) FROM clicks_hourly WHERE link_code = ?",
		code,
	).Scan(&mvClicks); err != nil {
		t.Fatalf("clicks_hourly query error = %v", err)
	}
	if mvClicks == 0 {
		t.Fatal("clicks_hourly contribution is zero")
	}

	cutoff := now.Truncate(time.Hour).Add(-24 * time.Hour)
	var rawClicks uint64
	if err := conn.QueryRow(ctx,
		"SELECT count() FROM clicks FINAL WHERE link_code = ? AND clicked_at >= ?",
		code, cutoff,
	).Scan(&rawClicks); err != nil {
		t.Fatalf("raw contribution query error = %v", err)
	}
	if rawClicks == 0 {
		t.Fatal("raw contribution is zero")
	}
}

func TestStatsDayBoundaryUnique(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("dayfixture")
	now := time.Now().UTC()
	boundary := now.Truncate(time.Hour).Add(-24 * time.Hour).Truncate(24 * time.Hour)

	t.Cleanup(func() {
		deleteStatsCode(t, conn, code)
	})

	evs := []events.ClickEvent{
		statsEvent(code, boundary.Add(-2*time.Hour), "shared"),
		statsEvent(code, boundary.Add(10*time.Hour), "shared"),
		statsEvent(code, boundary.Add(16*time.Hour), "shared"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}

	from := boundary.Add(-24 * time.Hour)
	to := boundary.Add(20 * time.Hour)
	stats, err := repo.Stats(ctx, code, from, to, "day")
	if err != nil {
		t.Fatalf("Stats(day) error = %v", err)
	}
	if stats.TotalClicks != 3 {
		t.Fatalf("total_clicks = %d, want 3", stats.TotalClicks)
	}
	if stats.UniqueVisitors != 1 {
		t.Fatalf("unique_visitors = %d, want 1", stats.UniqueVisitors)
	}
	if stats.Approximate {
		t.Fatal("Approximate = true, want false")
	}
	if len(stats.Series) != 2 {
		t.Fatalf("series len = %d, want 2 days", len(stats.Series))
	}

	var boundaryPoint *SeriesPoint
	for i := range stats.Series {
		if stats.Series[i].TS.Equal(boundary) {
			boundaryPoint = &stats.Series[i]
			break
		}
	}
	if boundaryPoint == nil {
		t.Fatalf("series does not contain boundary day %v: %+v", boundary, stats.Series)
	}
	if boundaryPoint.Clicks != 2 {
		t.Fatalf("boundary day clicks = %d, want 2", boundaryPoint.Clicks)
	}
	if boundaryPoint.UniqueVisitors != 1 {
		t.Fatalf("boundary day unique = %d, want 1", boundaryPoint.UniqueVisitors)
	}
}

func TestStatsPartialBoundaries(t *testing.T) {
	tests := []struct {
		name     string
		duration time.Duration
		group    string
	}{
		{name: "48h hour", duration: 48 * time.Hour, group: "hour"},
		{name: "48h day", duration: 48 * time.Hour, group: "day"},
		{name: "30h hour", duration: 30 * time.Hour, group: "hour"},
		{name: "30h day", duration: 30 * time.Hour, group: "day"},
	}

	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code := testCode("partialfixture")
			t.Cleanup(func() {
				deleteStatsCode(t, conn, code)
			})

			now := time.Now().UTC()
			from := now.Add(-tt.duration).Add(-37 * time.Minute)
			to := now.Add(-17 * time.Minute)
			evs := []events.ClickEvent{
				statsEvent(code, from.Add(5*time.Minute), "a"),
				statsEvent(code, from.Add(10*time.Minute), "a"),
				statsEvent(code, from.Add(65*time.Minute), "b"),
				statsEvent(code, from.Add(2*time.Hour), "c"),
				statsEvent(code, to.Add(-5*time.Minute), "c"),
				statsEvent(code, to.Add(-time.Minute), "d"),
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := repo.InsertBatch(ctx, evs); err != nil {
				t.Fatalf("InsertBatch() error = %v", err)
			}

			var rawClicks, rawUnique uint64
			if err := conn.QueryRow(ctx,
				`SELECT count(), uniqExact(ip_hash)
				 FROM clicks FINAL
				 WHERE link_code = ? AND clicked_at >= ? AND clicked_at <= ?`,
				code, from, to,
			).Scan(&rawClicks, &rawUnique); err != nil {
				t.Fatalf("raw comparison query error = %v", err)
			}

			stats, err := repo.Stats(ctx, code, from, to, tt.group)
			if err != nil {
				t.Fatalf("Stats(%s) error = %v", tt.group, err)
			}
			if stats.TotalClicks != rawClicks {
				t.Fatalf("total_clicks = %d, raw exact = %d", stats.TotalClicks, rawClicks)
			}
			if stats.UniqueVisitors != rawUnique {
				t.Fatalf("unique_visitors = %d, raw exact = %d", stats.UniqueVisitors, rawUnique)
			}
			if stats.Approximate {
				t.Fatal("Approximate = true, want false")
			}

			var seriesClicks uint64
			for _, point := range stats.Series {
				seriesClicks += point.Clicks
			}
			if seriesClicks != stats.TotalClicks {
				t.Fatalf("series clicks sum = %d, total_clicks = %d", seriesClicks, stats.TotalClicks)
			}
		})
	}
}

func TestStatsTopReferersDevices(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("topfixture")
	now := time.Now().UTC()
	clickedAt := now.Add(-time.Hour)
	from := now.Add(-3 * time.Hour)
	to := now.Add(-30 * time.Minute)

	t.Cleanup(func() {
		deleteStatsCode(t, conn, code)
	})

	specs := []struct {
		ip, referer, device string
	}{
		{ip: "a", referer: "", device: "mobile"},
		{ip: "b", referer: "", device: "mobile"},
		{ip: "c", referer: "", device: "mobile"},
		{ip: "d", referer: "", device: "desktop"},
		{ip: "a", referer: "A", device: "desktop"},
		{ip: "b", referer: "A", device: "desktop"},
		{ip: "c", referer: "A", device: "tablet"},
		{ip: "d", referer: "B", device: "tablet"},
		{ip: "a", referer: "B", device: "watch"},
		{ip: "b", referer: "B", device: "other"},
	}

	evs := make([]events.ClickEvent, 0, len(specs))
	for i, spec := range specs {
		evs = append(evs, statsEventWithRefererDevice(
			code,
			clickedAt.Add(time.Duration(i)*time.Millisecond),
			spec.ip,
			spec.referer,
			spec.device,
		))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}

	stats, err := repo.Stats(ctx, code, from, to, "hour")
	if err != nil {
		t.Fatalf("Stats() error = %v", err)
	}
	if stats.TotalClicks != 10 {
		t.Fatalf("total_clicks = %d, want 10", stats.TotalClicks)
	}
	if stats.UniqueVisitors != 4 {
		t.Fatalf("unique_visitors = %d, want 4", stats.UniqueVisitors)
	}
	if len(stats.TopReferers) != 3 {
		t.Fatalf("top referers = %d, want 3", len(stats.TopReferers))
	}
	wantReferers := []RefererStat{
		{Referer: "(direct)", Clicks: 4},
		{Referer: "A", Clicks: 3},
		{Referer: "B", Clicks: 3},
	}
	for i, want := range wantReferers {
		if stats.TopReferers[i] != want {
			t.Fatalf("top referers[%d] = %+v, want %+v", i, stats.TopReferers[i], want)
		}
	}

	if stats.Devices == nil {
		t.Fatal("devices map is nil")
	}
	wantDevices := map[string]uint64{
		"mobile":  3,
		"desktop": 3,
		"tablet":  2,
		"other":   2,
	}
	for device, want := range wantDevices {
		if got := stats.Devices[device]; got != want {
			t.Fatalf("devices[%q] = %d, want %d", device, got, want)
		}
	}
	var deviceTotal uint64
	for _, count := range stats.Devices {
		deviceTotal += count
	}
	if deviceTotal != stats.TotalClicks {
		t.Fatalf("devices sum = %d, total_clicks = %d", deviceTotal, stats.TotalClicks)
	}
}

func TestStatsLongUnique(t *testing.T) {
	conn := openIntegrationConn(t)
	repo := NewRepo(conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	code := testCode("longfixture")
	now := time.Now().UTC()
	oldHour := now.Add(-10 * 24 * time.Hour).Truncate(time.Hour)
	recentHour := now.Add(-2 * time.Hour).Truncate(time.Hour)

	t.Cleanup(func() {
		deleteStatsCode(t, conn, code)
	})

	evs := []events.ClickEvent{
		statsEvent(code, oldHour, "x"),
		statsEvent(code, oldHour.Add(time.Millisecond), "y"),
		statsEvent(code, recentHour, "y"),
		statsEvent(code, recentHour.Add(time.Millisecond), "z"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := repo.InsertBatch(ctx, evs); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}

	from := now.Add(-11 * 24 * time.Hour)
	to := now.Add(-time.Hour)
	stats, err := repo.Stats(ctx, code, from, to, "hour")
	if err != nil {
		t.Fatalf("Stats() error = %v", err)
	}
	if stats.TotalClicks != 4 {
		t.Fatalf("total_clicks = %d, want 4", stats.TotalClicks)
	}
	if stats.UniqueVisitors != 3 {
		t.Fatalf("unique_visitors = %d, want 3, not sum of hourly unique", stats.UniqueVisitors)
	}
	if !stats.Approximate {
		t.Fatal("Approximate = false, want true for range > 7 days")
	}
	if len(stats.Series) == 0 {
		t.Fatal("series is nil or empty")
	}
}
