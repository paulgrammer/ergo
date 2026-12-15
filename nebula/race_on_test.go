//go:build race

package nebula

// raceEnabled skips the tests that run real Nebula instances: Nebula v1.11's
// disabled tun device races between Close and Read, which the detector reports.
const raceEnabled = true
