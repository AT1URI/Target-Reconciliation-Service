package core

import (
	"errors"
	"testing"
	"time"
)

func TestIdempotencyContract_EnforceExactlyOnce(t *testing.T) {
	contract := NewIdempotencyContract(1 * time.Minute)
	now := time.Now()

	// 1. Acquire new key
	completed, err := contract.Acquire("req-123", "hash-abc", now)
	if err != nil || completed {
		t.Fatalf("expected fresh acquire, got completed=%v, err=%v", completed, err)
	}

	// 2. Concurrent in-flight check
	_, err = contract.Acquire("req-123", "hash-abc", now)
	if !errors.Is(err, ErrIdempotencyInFlight) {
		t.Fatalf("expected ErrIdempotencyInFlight, got %v", err)
	}

	// 3. Complete key
	contract.Complete("req-123")

	// 4. Replay with same hash -> returns completed=true, nil
	completed, err = contract.Acquire("req-123", "hash-abc", now)
	if err != nil || !completed {
		t.Fatalf("expected completed=true on replay, got completed=%v, err=%v", completed, err)
	}

	// 5. Reuse with conflicting payload hash -> error
	_, err = contract.Acquire("req-123", "hash-different", now)
	if !errors.Is(err, ErrIdempotencyHashMismatch) {
		t.Fatalf("expected ErrIdempotencyHashMismatch, got %v", err)
	}
}

func TestIdempotencyContract_TrimReleaseAndPrune(t *testing.T) {
	contract := NewIdempotencyContract(1 * time.Minute)
	now := time.Now()

	if _, err := contract.Acquire("   ", "hash", now); !errors.Is(err, ErrMissingIdempotencyKey) {
		t.Fatalf("expected ErrMissingIdempotencyKey for whitespace key, got %v", err)
	}

	if _, err := contract.Acquire("  job-1  ", "h1", now); err != nil {
		t.Fatalf("unexpected acquire error: %v", err)
	}
	contract.Release("job-1")

	if _, err := contract.Acquire("job-1", "h1", now); err != nil {
		t.Fatalf("expected retry acquire to succeed after Release, got %v", err)
	}
	contract.Complete("  job-1  ")

	// Release must not remove already-completed records.
	contract.Release("job-1")
	if pruned := contract.PruneExpired(now.Add(2 * time.Minute)); pruned != 1 {
		t.Fatalf("expected 1 pruned expired record, got %d", pruned)
	}
}
