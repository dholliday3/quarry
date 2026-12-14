package connutil

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

func TestRetryWait(t *testing.T) {
	var slept []time.Duration
	r := Retry{Name: "x", Log: slog.New(slog.DiscardHandler), Sleep: func(_ context.Context, d time.Duration) error {
		slept = append(slept, d)
		return nil
	}}
	cause := errors.New("429")
	if err := r.Wait(context.Background(), 1, -time.Second, cause); err != nil || slept[0] != 0 {
		t.Fatalf("a wait in the past is no wait: %v %v", err, slept)
	}
	if err := r.Wait(context.Background(), 1, MaxWait+time.Second, cause); !errors.Is(err, cause) {
		t.Errorf("a wait past MaxWait ends the run: %v", err)
	}
	if err := r.Wait(context.Background(), maxAttempts, time.Second, cause); !errors.Is(err, cause) {
		t.Errorf("the last attempt ends the run: %v", err)
	}
	if len(slept) != 1 {
		t.Errorf("slept %v", slept)
	}
}
