//go:build race

package keyshop

// raceBuild reports a race-detector build. The pure-Go SQLite scans run
// several times slower under it, so the sanity timing asserts fall back to a
// calibrated baseline, like TestModelUsageColdSanity does.
const raceBuild = true
