package flight

import (
	"errors"
	"regexp"
	"time"
)

var idPattern = regexp.MustCompile(`^[A-Z0-9][A-Z0-9_-]{0,63}$`)
var codePattern = regexp.MustCompile(`^[A-Z]{3}$`)

type Event struct {
	EventID             string    `json:"event_id"`
	FlightID            string    `json:"flight_id"`
	Sequence            int64     `json:"sequence"`
	Origin              string    `json:"origin"`
	Destination         string    `json:"destination"`
	Gate                string    `json:"gate"`
	Status              string    `json:"status"`
	DelayMinutes        int       `json:"delay_minutes"`
	InboundDelayMinutes int       `json:"inbound_delay_minutes"`
	WeatherSeverity     float64   `json:"weather_severity"`
	TurnaroundMinutes   int       `json:"turnaround_minutes"`
	OccurredAt          time.Time `json:"occurred_at"`
}

func ValidID(s string) bool { return idPattern.MatchString(s) }
func (e Event) Validate() error {
	if !ValidID(e.EventID) || !ValidID(e.FlightID) || e.Sequence < 1 {
		return errors.New("invalid event_id, flight_id or sequence")
	}
	if !codePattern.MatchString(e.Origin) || !codePattern.MatchString(e.Destination) || e.Origin == e.Destination {
		return errors.New("invalid origin or destination")
	}
	switch e.Status {
	case "scheduled", "boarding", "delayed", "departed", "cancelled":
	default:
		return errors.New("invalid status")
	}
	if len(e.Gate) > 16 || e.DelayMinutes < 0 || e.DelayMinutes > 1440 || e.InboundDelayMinutes < 0 || e.InboundDelayMinutes > 1440 || e.WeatherSeverity < 0 || e.WeatherSeverity > 1 || e.TurnaroundMinutes < 0 || e.TurnaroundMinutes > 1440 || e.OccurredAt.IsZero() {
		return errors.New("invalid gate, delay, weather, turnaround or timestamp")
	}
	return nil
}
