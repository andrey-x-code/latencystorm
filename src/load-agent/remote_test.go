package main

import (
	"testing"
	"time"

	contracts "github.com/andrey-x-code/latencystorm/contracts/go/gen/latencystorm/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestPrepareConfigAssignedShare проверяет, что движок получает долю агента из общего плана.
func TestPrepareConfigAssignedShare(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		share uint32
		valid bool
	}{
		{name: "remainder", share: 101, valid: true},
		{name: "single agent", share: 301, valid: true},
		{name: "zero share", share: 0},
		{name: "above total", share: 302},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assignment := &contracts.PrepareAssignment{
				RunId:           uuid.NewString(),
				AssignmentId:    uuid.NewString(),
				AssignedRps:     test.share,
				PrepareDeadline: timestamppb.New(time.Now().Add(time.Minute)),
				Snapshot: &contracts.ScenarioSnapshot{
					Revision:               1,
					Request:                &contracts.HttpRequestSpec{Method: "GET", Url: "http://demo-target:8080/"},
					TotalRps:               301,
					DurationMs:             1000,
					RequestTimeoutMs:       1000,
					MaxConcurrencyPerAgent: 4,
					MaxResponseBodyBytes:   1024,
					DrainTimeoutMs:         2000,
				},
			}
			config, err := prepareConfig(assignment)
			if (err == nil) != test.valid {
				t.Fatalf("prepareConfig error = %v, valid = %t", err, test.valid)
			}
			if test.valid && config.RPS != int(test.share) {
				t.Fatalf("generator RPS = %d, want %d", config.RPS, test.share)
			}
		})
	}
}
