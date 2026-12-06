// Command gbench measures the real-time guardrails (make guardrail-bench):
//
//	gbench offline   false-kill rate (A/A, sequential vs naive) and detection
//	                 power, driving the production engine with simulated
//	                 per-minute counts
//	gbench ttk       time to kill, end to end on the live stack (N trials)
//	gbench incident  platform-incident guard on the live stack
//	gbench statesize join-state memory and checkpoint size by tracked units
//	gbench new-experiment -key K
//	                 creates a 50/50 experiment with auto-kill on, starts it
//	                 and prints its id (make guardrail-demo)
//
// Results go to docs/results/guardrails/.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gbench offline|ttk|incident|statesize|new-experiment [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "offline":
		err = offline(os.Args[2:])
	case "ttk":
		err = ttk(os.Args[2:])
	case "incident":
		err = incident(os.Args[2:])
	case "statesize":
		err = statesize(os.Args[2:])
	case "new-experiment":
		err = newExperimentCmd(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "gbench:", err)
		os.Exit(1)
	}
}
