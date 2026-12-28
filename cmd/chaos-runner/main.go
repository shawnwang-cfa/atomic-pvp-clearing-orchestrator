package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/chaos"
)

func main() {
	markdown := flag.Bool("markdown", false, "output GitHub-flavored Markdown scorecard")
	jsonOut := flag.Bool("json", false, "output JSON report")
	flag.Parse()

	report := chaos.RunFullChaosSuite()
	switch {
	case *markdown:
		fmt.Print(report.FormatMarkdown())
	case *jsonOut:
		fmt.Println(report.MarshalJSONString())
	default:
		fmt.Println("=== Atomic PvP/DvP Clearing Orchestrator — Chaos & Fault Injection Suite ===")
		for _, s := range report.Scenarios {
			badge := "PASS"
			if !s.Passed {
				badge = "FAIL"
			}
			fmt.Printf("[%s] %-42s sagas=%3d settled=%3d refunded=%2d aborted=%d faults=%3d reorgs=%d stuck=%d herstatt=%d (%s)\n",
				badge, s.Name, s.SagasTotal, s.Settled, s.Refunded, s.Aborted,
				s.FaultsInjected, s.ReorgsDetected, s.StuckFundsMicro, s.HerstattViolations, s.Duration.Round(1e6))
			if !s.Passed {
				fmt.Printf("       ERROR: %s\n", s.Error)
			}
		}
		fmt.Printf("\nSummary: %d/%d PASS | Sagas=%d | Stuck Funds=%d | Herstatt Violations=%d | Conservation Errors=%d | Duration=%s\n",
			report.PassedScenarios, report.TotalScenarios, report.TotalSagasTested,
			report.TotalStuckFunds, report.TotalHerstattErrs, report.TotalConservation, report.TotalDuration.Round(1e6))
	}

	if report.PassedScenarios != report.TotalScenarios {
		os.Exit(1)
	}
}
