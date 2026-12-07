package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/vovkqw/shortlink-analytics/internal/analytics"
	"github.com/vovkqw/shortlink-analytics/internal/link"
)

const (
	statsDefaultRange = 24 * time.Hour
	statsMaxRange     = 90 * 24 * time.Hour
)

// LinkGetter looks up a link by code.
type LinkGetter interface {
	Get(ctx context.Context, code string) (link.Link, error)
}

// StatsRepository returns click statistics for a link.
type StatsRepository interface {
	Stats(ctx context.Context, code string, from, to time.Time, group string) (analytics.Stats, error)
}

// StatsMetrics records stats request counts by group.
type StatsMetrics interface {
	StatsRequest(group string)
}

// NewStatsHandler returns the handler for GET /api/v1/links/{code}/stats.
func NewStatsHandler(links LinkGetter, stats StatsRepository, logger *slog.Logger, metrics ...StatsMetrics) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}

	var statsMetrics StatsMetrics
	if len(metrics) > 0 {
		statsMetrics = metrics[0]
	}

	return func(w http.ResponseWriter, r *http.Request) {
		code := chi.URLParam(r, "code")
		now := time.Now().UTC()

		group := r.URL.Query().Get("group")
		if group == "" {
			group = "hour"
		}
		if group != "hour" && group != "day" {
			WriteProblem(w, r, http.StatusBadRequest, "invalid request", "invalid group")
			return
		}
		if statsMetrics != nil {
			statsMetrics.StatsRequest(group)
		}

		from, to, err := statsRange(r, now)
		if err != nil {
			WriteProblem(w, r, http.StatusBadRequest, "invalid request", err.Error())
			return
		}

		if _, err := links.Get(r.Context(), code); err != nil {
			if errors.Is(err, link.ErrNotFound) {
				WriteProblem(w, r, http.StatusNotFound, "not found", "link not found")
				return
			}
			if errors.Is(err, link.ErrUnavailable) {
				WriteProblem(w, r, http.StatusServiceUnavailable, "service unavailable", "dependency unavailable")
				return
			}
			logger.ErrorContext(r.Context(), "link lookup failed",
				"error", err,
				"request_id", middleware.GetReqID(r.Context()),
			)
			WriteProblem(w, r, http.StatusInternalServerError, "internal error", "internal error")
			return
		}

		result, err := stats.Stats(r.Context(), code, from, to, group)
		if err != nil {
			if errors.Is(err, analytics.ErrStatsUnavailable) {
				WriteProblem(w, r, http.StatusServiceUnavailable, "service unavailable", "stats unavailable")
				return
			}
			logger.ErrorContext(r.Context(), "stats failed",
				"error", err,
				"request_id", middleware.GetReqID(r.Context()),
			)
			WriteProblem(w, r, http.StatusInternalServerError, "internal error", "internal error")
			return
		}

		response := StatsResponse{
			Code:           code,
			From:           from,
			To:             to,
			TotalClicks:    result.TotalClicks,
			UniqueVisitors: result.UniqueVisitors,
			Series:         make([]StatsSeriesPoint, 0, len(result.Series)),
			TopReferers:    make([]TopReferer, 0, len(result.TopReferers)),
			Devices: map[string]uint64{
				"mobile":  0,
				"desktop": 0,
				"tablet":  0,
				"other":   0,
			},
			Approximate: result.Approximate,
		}
		for _, point := range result.Series {
			response.Series = append(response.Series, StatsSeriesPoint{
				TS:             point.TS.UTC(),
				Clicks:         point.Clicks,
				UniqueVisitors: point.UniqueVisitors,
			})
		}
		for _, referer := range result.TopReferers {
			response.TopReferers = append(response.TopReferers, TopReferer{
				Referer: referer.Referer,
				Clicks:  referer.Clicks,
			})
		}
		for device, clicks := range result.Devices {
			response.Devices[device] = clicks
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if err := json.NewEncoder(w).Encode(response); err != nil {
			logger.ErrorContext(r.Context(), "write stats response failed", "error", err)
		}
	}
}

func statsRange(r *http.Request, now time.Time) (from, to time.Time, err error) {
	rawFrom := r.URL.Query().Get("from")
	rawTo := r.URL.Query().Get("to")

	switch {
	case rawFrom == "" && rawTo == "":
		to = now
		from = to.Add(-statsDefaultRange)
	case rawTo == "":
		from, err = time.Parse(time.RFC3339, rawFrom)
		if err != nil {
			return time.Time{}, time.Time{}, errors.New("invalid from")
		}
		to = now
	case rawFrom == "":
		to, err = time.Parse(time.RFC3339, rawTo)
		if err != nil {
			return time.Time{}, time.Time{}, errors.New("invalid to")
		}
		from = to.Add(-statsDefaultRange)
	default:
		from, err = time.Parse(time.RFC3339, rawFrom)
		if err != nil {
			return time.Time{}, time.Time{}, errors.New("invalid from")
		}
		to, err = time.Parse(time.RFC3339, rawTo)
		if err != nil {
			return time.Time{}, time.Time{}, errors.New("invalid to")
		}
	}

	from = from.UTC()
	to = to.UTC()
	if from.After(to) {
		return time.Time{}, time.Time{}, errors.New("from must not be after to")
	}
	if to.Sub(from) > statsMaxRange {
		return time.Time{}, time.Time{}, errors.New("range must not exceed 90 days")
	}
	if to.After(now) {
		return time.Time{}, time.Time{}, errors.New("to must not be in the future")
	}

	return from, to, nil
}
