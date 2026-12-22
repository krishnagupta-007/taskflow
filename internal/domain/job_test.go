package domain

import (
	"encoding/json"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	tests := []struct{name string; task string; payload string; wantErr bool}{
		{"valid", "email", `{"to":"dev@example.com"}`, false},
		{"empty task", "", `{}`, true},
		{"invalid json", "email", `{broken`, true},
		{"null payload", "email", `null`, true},
	}
	for _, tt := range tests { t.Run(tt.name, func(t *testing.T) {
		err := Validate(tt.task, json.RawMessage(tt.payload))
		if (err != nil) != tt.wantErr { t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr) }
	}) }
}

func TestRetryDelay(t *testing.T) {
	tests := []struct{attempt int; want time.Duration}{
		{1, 2*time.Second}, {2, 4*time.Second}, {3, 8*time.Second}, {8, 256*time.Second}, {9, 256*time.Second}, {0, 2*time.Second},
	}
	for _, tt := range tests { if got := RetryDelay(tt.attempt); got != tt.want { t.Errorf("RetryDelay(%d) = %v, want %v", tt.attempt, got, tt.want) } }
}
