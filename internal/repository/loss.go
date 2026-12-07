package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

const (
	lossMaxPoints     = 600              // points per generation the screen draws
	lossMinResolution = 15 * time.Second // the metrics scrape interval: finer steps repeat samples
	lossScrapeWindow  = "5m"             // fallback average for trainer images without train_loss_avg
)

// LossMetrics reads a job's loss curve from the metrics store (Mimir, GPU_METRICS_URL) (GPU-367).
// The trainer exports train_current_step · train_loss · train_loss_avg per job_id and generation;
// samples at the same time are joined into (step, loss) points.
type LossMetrics struct {
	endpoint string
	client   *http.Client
}

func NewLossMetrics(endpoint string) *LossMetrics {
	return &LossMetrics{endpoint: strings.TrimRight(endpoint, "/"), client: &http.Client{Timeout: 8 * time.Second}}
}

// Generation returns one generation's curve between start and end, in time order, and its source:
// step_average (train_loss_avg), time_average (older trainer images) or none. No endpoint means no
// curve, not an error. Querying each generation over its own run keeps the resolution fine when
// generations are days apart.
func (m *LossMetrics) Generation(ctx context.Context, jobID string, gen int, start, end time.Time) ([]model.LossPoint, string, error) {
	if m.endpoint == "" || !end.After(start) {
		return nil, model.LossSourceNone, nil
	}
	res := end.Sub(start) / lossMaxPoints
	if res < lossMinResolution {
		res = lossMinResolution
	}
	res = res.Truncate(time.Second)
	sel := `{job_id=` + strconv.Quote(jobID) + `,generation=` + strconv.Quote(strconv.Itoa(gen)) + `}`
	// max: every rank exports the same all-reduced loss and step
	steps, err := m.rangeQuery(ctx, `max(train_current_step`+sel+`)`, start, end, res)
	if err != nil {
		return nil, "", err
	}
	source := model.LossSourceStepAverage
	loss, err := m.rangeQuery(ctx, `max(train_loss_avg`+sel+`)`, start, end, res)
	if err != nil {
		return nil, "", err
	}
	if len(loss) == 0 {
		source = model.LossSourceTimeAverage
		if loss, err = m.rangeQuery(ctx, `max(avg_over_time(train_loss`+sel+`[`+lossScrapeWindow+`]))`, start, end, res); err != nil {
			return nil, "", err
		}
	}
	times := make([]int64, 0, len(steps))
	for at := range steps {
		times = append(times, at)
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	var points []model.LossPoint
	for _, at := range times {
		if l, ok := loss[at]; ok && steps[at] > 0 {
			points = append(points, model.LossPoint{Step: int64(steps[at]), Loss: l})
		}
	}
	if len(points) == 0 {
		source = model.LossSourceNone
	}
	return points, source, nil
}

// rangeQuery returns unix second → value of an aggregated (single-series) query, without NaN · Inf samples.
func (m *LossMetrics) rangeQuery(ctx context.Context, query string, start, end time.Time, res time.Duration) (map[int64]float64, error) {
	params := url.Values{
		"query":   {query},
		"start":   {strconv.FormatInt(start.Unix(), 10)},
		"end":     {strconv.FormatInt(end.Unix(), 10)},
		"step":    {strconv.FormatInt(int64(res/time.Second), 10)},
		"timeout": {"5s"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.endpoint+"/api/v1/query_range?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics HTTP %d", resp.StatusCode)
	}
	var body struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Values [][2]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&body) != nil || body.Status != "success" || body.Data.ResultType != "matrix" {
		return nil, fmt.Errorf("invalid metrics response")
	}
	out := map[int64]float64{}
	for _, series := range body.Data.Result {
		for _, pair := range series.Values {
			var at float64
			var text string
			if json.Unmarshal(pair[0], &at) != nil || json.Unmarshal(pair[1], &text) != nil {
				continue
			}
			v, err := strconv.ParseFloat(text, 64)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				continue
			}
			out[int64(at)] = v
		}
	}
	return out, nil
}
