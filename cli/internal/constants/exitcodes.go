package constants

// Process exit codes of the spt CLI. The verification codes (0, 1 and 20) are stable public
// automation contracts; ExitCodeArgumentError reports a command-line argument error and is distinct
// from a run failure.
const (
	ExitCodeSuccess             = 0
	ExitCodeWorkloadFailure     = 1
	ExitCodeArgumentError       = 2
	ExitCodeIntegrityCorruption = 20
	// ExitCodeUpdateAvailable is what spt update --check exits with when a newer release exists.
	ExitCodeUpdateAvailable = 10
)
