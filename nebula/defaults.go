package nebula

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// DefaultLighthousePort is the UDP port a lighthouse listens on when
	// Options.ListenPort is not set.
	DefaultLighthousePort = 4242
	// DefaultListenHost is the address Nebula binds its UDP socket to.
	DefaultListenHost = "0.0.0.0"
	// FirewallAny matches any port, protocol or host in a FirewallRule.
	FirewallAny = "any"

	DefaultRouteWeight   int           = 100
	DefaultRetryInterval time.Duration = 3 * time.Second

	DefaultRenewCheckInterval time.Duration = 10 * time.Minute

	// DefaultRadarInterval is how often Nebula is reported to radar
	// (Options.Radar).
	DefaultRadarInterval time.Duration = 5 * time.Second

	// CronJobRenewCheck is the cron job running the renewal check when
	// Enrollment.RenewCheckSpec is set.
	CronJobRenewCheck gen.Atom = "nebula_renew_check"

	DefaultCAName  = "ergo-nebula-ca"
	DefaultCATTL   = 10 * 365 * 24 * time.Hour
	DefaultCertTTL = 30 * 24 * time.Hour

	// Automatic CA rotation (AuthorityOptions.Rotation).
	DefaultRotateBefore        = 90 * 24 * time.Hour
	DefaultRotateStage         = 24 * time.Hour
	DefaultRotateCheckInterval = time.Hour

	// Name is the application name.
	Name gen.Atom = "nebula"

	// EventName is the node event the tunnel actor publishes MessageUp and
	// MessageDown to. Subscribe with Monitor or Link.
	EventName gen.Atom = "nebula"

	// MembershipEvent is the event a signer node publishes Membership to.
	MembershipEvent gen.Atom = "nebula_membership"

	nameSup      gen.Atom = "nebula_sup"
	nameTunnel   gen.Atom = "nebula_tunnel"
	nameSigner   gen.Atom = "nebula_signer"
	nameEnroller gen.Atom = "nebula_enroller"
	nameRadar    gen.Atom = "nebula_radar"
	nameElection gen.Atom = "nebula_election"
)

// stopTimeout bounds how long a stop waits for Nebula's readers to exit.
// Nebula v1.11's disabled tun device can leave a reader blocked forever when
// it is closed right after start (it nils its channel while a reader is about
// to receive from it); a node must not hang on that during shutdown.
const stopTimeout = 5 * time.Second
