package analytics

import (
	"fmt"
	"math"
	"testing"
)

func TestPriorWindowAndStrictThreshold(t *testing.T) {
	previous := make([]Baseline, WindowSize)
	for i := range previous {
		previous[i] = Baseline{CPU: float64(39 + 2*(i%2)), RPS: 500}
	}
	source := Source{Previous: previous, Event: Event{CPU: 42, RPS: 500}}
	result := Analyze(source)
	if !result.Ready || *result.CPU.Forecast != 40 || math.Abs(*result.CPU.ZScore-2) > 1e-10 || result.Anomaly {
		t.Fatalf("unexpected result at 2 sigma: %+v", result.CPU)
	}
	source.Event.RPS = 501
	result = Analyze(source)
	if !result.RPS.Anomaly || result.RPS.ZScore != nil {
		t.Fatalf("expected anomaly with zero variance: %+v", result.RPS)
	}
	source.Previous = source.Previous[:WindowSize-1]
	if result := Analyze(source); result.Ready || result.Anomaly {
		t.Fatalf("warm-up must not flag anomalies: %+v", result)
	}
}

func TestSyntheticStream(t *testing.T) {
	const count = 5000
	const tolerance = 0.15
	var previous []Baseline
	var tp, tn, fp, fn, forecasts, withinTolerance int
	var absoluteError, observedRPS float64

	for i := 0; i < count; i++ {
		phase := float64(i)
		event := Event{
			CPU: 40 + 3*math.Sin(phase*0.49) + 1.5*math.Sin(phase*0.024),
			RPS: 500 + 16*math.Sin(phase*0.63) + 12*math.Sin(phase*0.018),
		}
		injected := i >= WindowSize && i%71 == 0
		if injected {
			event.CPU += 28
			event.RPS += 230
		}
		result := Analyze(Source{Event: event, Previous: previous})
		if result.Ready {
			switch {
			case injected && result.Anomaly:
				tp++
			case injected:
				fn++
			case result.Anomaly:
				fp++
			default:
				tn++
			}
			difference := math.Abs(event.RPS - *result.RPS.Forecast)
			if !injected {
				forecasts++
				absoluteError += difference
				observedRPS += event.RPS
				if difference/event.RPS <= tolerance {
					withinTolerance++
				}
			}
		}
		previous = append([]Baseline{{CPU: event.CPU, RPS: event.RPS}}, previous...)
		if len(previous) > WindowSize {
			previous = previous[:WindowSize]
		}
	}
	predictionAccuracy := float64(withinTolerance) / float64(forecasts)
	detectorAccuracy := float64(tp+tn) / float64(tp+tn+fp+fn)
	recall := float64(tp) / float64(tp+fn)
	falsePositiveRate := float64(fp) / float64(fp+tn)
	fmt.Printf("Synthetic events: %d (%d warm-up)\n", count, WindowSize)
	fmt.Printf("Confusion matrix: TP=%d TN=%d FP=%d FN=%d\n", tp, tn, fp, fn)
	fmt.Printf("Detection accuracy: %.2f%% | Recall: %.2f%%\n", 100*detectorAccuracy, 100*recall)
	fmt.Printf("False positive rate: %.2f%%\n", 100*falsePositiveRate)
	fmt.Printf("Forecast within 15%%: %.2f%% (%d of %d normal events)\n",
		100*predictionAccuracy, withinTolerance, forecasts)
	fmt.Printf("Forecast WAPE on normal events: %.2f%%\n", 100*absoluteError/observedRPS)
	if detectorAccuracy <= 0.70 || recall <= 0.70 || predictionAccuracy <= 0.70 || falsePositiveRate >= 0.10 {
		t.Fatal("synthetic quality targets were not met")
	}
}
