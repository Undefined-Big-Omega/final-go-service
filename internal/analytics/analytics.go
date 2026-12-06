package analytics

import (
	"math"
	"time"
)

const WindowSize = 50
const Threshold = 2.0

type Event struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}

type Baseline struct {
	CPU float64 `json:"cpu"`
	RPS float64 `json:"rps"`
}

type Source struct {
	Version  int64      `json:"version"`
	Event    Event      `json:"event"`
	Previous []Baseline `json:"previous"`
}

type Signal struct {
	Forecast *float64 `json:"forecast"`
	StdDev   *float64 `json:"standard_deviation"`
	ZScore   *float64 `json:"z_score"`
	Anomaly  bool     `json:"anomaly"`
}

type Result struct {
	Version    int64  `json:"version"`
	Event      Event  `json:"event"`
	WindowSize int    `json:"window_size"`
	Ready      bool   `json:"ready"`
	CPU        Signal `json:"cpu"`
	RPS        Signal `json:"rps"`
	Anomaly    bool   `json:"anomaly"`
}

type moments struct {
	count int
	mean  float64
	m2    float64
}

// Welford's update avoids subtracting two large, nearly equal sums.
func (m *moments) add(value float64) {
	m.count++
	delta := value - m.mean
	m.mean += delta / float64(m.count)
	m.m2 += delta * (value - m.mean)
}

func (m moments) evaluate(value float64, ready bool) Signal {
	if m.count == 0 {
		return Signal{}
	}
	sigma := math.Sqrt(math.Max(0, m.m2/float64(m.count)))
	signal := Signal{Forecast: &m.mean, StdDev: &sigma}
	if !ready {
		return signal
	}
	delta := math.Abs(value - m.mean)
	if sigma == 0 {
		signal.Anomaly = delta > 0
		return signal
	}
	z := (value - m.mean) / sigma
	if !math.IsInf(z, 0) {
		signal.ZScore = &z
	}
	signal.Anomaly = delta > Threshold*sigma
	return signal
}

func Analyze(source Source) Result {
	previous := source.Previous
	if len(previous) > WindowSize {
		previous = previous[:WindowSize]
	}
	var cpu, rps moments
	for _, event := range previous {
		cpu.add(event.CPU)
		rps.add(event.RPS)
	}
	ready := len(previous) == WindowSize
	result := Result{
		Version: source.Version, Event: source.Event, WindowSize: len(previous), Ready: ready,
		CPU: cpu.evaluate(source.Event.CPU, ready), RPS: rps.evaluate(source.Event.RPS, ready),
	}
	result.Anomaly = result.CPU.Anomaly || result.RPS.Anomaly
	return result
}
