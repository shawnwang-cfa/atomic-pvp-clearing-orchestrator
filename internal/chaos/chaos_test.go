package chaos

import "testing"

func TestChaosSuiteAllScenarios(t *testing.T) {
	names := []string{
		"RPC_DISCONNECT_BEFORE_EXEC",
		"AMBIGUOUS_RPC_WRITE_AFTER_EXEC",
		"EVM_SHALLOW_REORG_LOCK_EVICTION",
		"EVM_DEEP_REORG_POST_REVEAL_FORWARD",
		"UNILATERAL_COUNTERPARTY_TIMEOUT",
		"DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM",
		"MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY",
		"CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE",
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			res, ok := RunScenarioByName(name)
			if !ok {
				t.Fatalf("unknown scenario %s", name)
			}
			if !res.Passed {
				t.Fatalf("scenario %s FAILED: %s (stuck=%d herstatt=%d conservation=%d)",
					res.Name, res.Error, res.StuckFundsMicro, res.HerstattViolations, res.ConservationErrors)
			}
			if res.StuckFundsMicro != 0 || res.HerstattViolations != 0 || res.ConservationErrors != 0 {
				t.Fatalf("invariant breach in %s: %+v", res.Name, res)
			}
		})
	}
}

func TestChaosMonteCarlo200ConcurrentSagas(t *testing.T) {
	res, ok := RunScenarioByName("MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS")
	if !ok {
		t.Fatal("missing Monte Carlo scenario")
	}
	if !res.Passed {
		t.Fatalf("Monte Carlo FAILED: %s (settled=%d refunded=%d stuck=%d herstatt=%d conservation=%d)",
			res.Error, res.Settled, res.Refunded, res.StuckFundsMicro, res.HerstattViolations, res.ConservationErrors)
	}
	t.Logf("Monte Carlo PASS: sagas=%d settled=%d refunded=%d faults=%d stuck=%d herstatt=%d conservation=%d dur=%s",
		res.SagasTotal, res.Settled, res.Refunded, res.FaultsInjected, res.StuckFundsMicro, res.HerstattViolations, res.ConservationErrors, res.Duration)
}
