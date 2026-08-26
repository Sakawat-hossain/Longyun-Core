package constant

var (
	Meta = true

	// Longyun Core's own release version, matching the tag on this repository.
	//
	// It said "1.10.0" until now, which was inherited and never true of
	// anything: not this fork's release, not the upstream it was built from.
	// A core that misreports its version is worse than one that reports
	// nothing, and it cost real time during the v1.19.30 rebase — there was no
	// way to ask a running core what it actually was.
	Version = "1.0.1"

	// The mihomo release this fork is rebased onto. Tracked separately because
	// Version follows our releases, not upstream's, so neither number can stand
	// in for the other. Update this whenever the fork is rebased.
	UpstreamVersion = "v1.19.30"

	BuildTime  = "unknown time"
	MihomoName = "Longyun Core"
)
