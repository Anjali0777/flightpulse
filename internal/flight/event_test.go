package flight

import (
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	good := Event{EventID: "E-1", FlightID: "FP100", Sequence: 1, Origin: "ORD", Destination: "LGA", Status: "scheduled", WeatherSeverity: 0.2, TurnaroundMinutes: 45, OccurredAt: time.Now()}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		edit func(*Event)
	}{
		{"sequence", func(e *Event) { e.Sequence = 0 }},
		{"id", func(e *Event) { e.FlightID = "bad/id" }},
		{"weather", func(e *Event) { e.WeatherSeverity = 1.1 }},
		{"status", func(e *Event) { e.Status = "unknown" }},
		{"airport", func(e *Event) { e.Destination = e.Origin }},
		{"timestamp", func(e *Event) { e.OccurredAt = time.Time{} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := good
			tc.edit(&e)
			if e.Validate() == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
