package nebula

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"sync"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/slackhq/nebula/cert"
)

// enroller obtains this node's credentials from a signer, renews them before
// they expire, and watches the signer's membership event. It hands everything
// to the tunnel actor, which applies it to Nebula in place.
//
// Renewal has two triggers: a one-shot timer at the renewal time, and a
// periodic check against the wall clock (an interval timer, or a cron job with
// RenewCheckSpec). The timer is precise; the check catches a timer that fired
// late because the host was suspended.
type enroller struct {
	act.Actor

	options    Enrollment
	plane      plane
	unsafe     *unsafeNetworks // set at run time by SetUnsafeNetworks
	signer     gen.Atom        // the signer that issued the current credentials
	enrolled   bool
	creds      Credentials
	membership *Membership
	watching   bool
	watched    gen.Atom // the signer whose membership event is watched
	renewAt    time.Time
	renewal    gen.CancelFunc
	retrying   bool // an enrollment retry is pending
	cronJob    bool
	renewals   uint64
	lateRenews uint64
	failures   uint64
}

func factoryEnroller() gen.ProcessBehavior {
	return &enroller{}
}

func (e *enroller) Init(args ...any) error {
	if len(args) < 2 {
		return fmt.Errorf("nebula enroller: expected 2 args (enrollment, plane), got %d", len(args))
	}
	options, ok := args[0].(Enrollment)
	if ok == false {
		return fmt.Errorf("nebula enroller: args[0] is not nebula.Enrollment")
	}
	p, ok := args[1].(plane)
	if ok == false {
		return fmt.Errorf("nebula enroller: args[1] is not the data plane")
	}
	e.options = options
	e.plane = p
	if len(args) > 2 {
		if u, ok := args[2].(*unsafeNetworks); ok {
			e.unsafe = u
		}
	}
	if e.unsafe == nil {
		e.unsafe = &unsafeNetworks{}
	}
	// A restarted enroller keeps the networks set at run time.
	if networks, ok := e.unsafe.get(); ok {
		e.options.UnsafeNetworks = networks
	}
	if e.options.now == nil {
		e.options.now = time.Now
	}

	if e.options.RenewCheckSpec != "" {
		job := gen.CronJob{
			Name:   CronJobRenewCheck,
			Spec:   e.options.RenewCheckSpec,
			Action: gen.CreateCronActionMessage(nameEnroller, gen.MessagePriorityNormal),
		}
		if err := e.Node().Cron().AddJob(job); err != nil {
			return fmt.Errorf("nebula enroller: renewal check cron job %q: %w", e.options.RenewCheckSpec, err)
		}
		e.cronJob = true
	} else {
		e.SendAfter(e.PID(), messageRenewCheck{}, e.options.RenewCheckInterval)
	}

	// Enroll from the mailbox, not here: the signer may be this node's own
	// signer, or a remote one that takes a while to answer.
	return e.Send(e.PID(), messageEnroll{})
}

func (e *enroller) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageEnroll:
		e.retrying = false
		e.enroll(m.renew)

	case messageRenewCheck:
		e.checkRenewal()
		e.SendAfter(e.PID(), messageRenewCheck{}, e.options.RenewCheckInterval)

	case gen.MessageCron:
		if m.Job == CronJobRenewCheck {
			e.checkRenewal()
		}

	case messageWatch:
		e.watch()

	case messageTunnelStarted:
		// A restarted tunnel lost what it had; hand it over again.
		if e.enrolled {
			e.toTunnel(messageCredentials{credentials: e.creds})
		}
		if e.membership != nil {
			e.toTunnel(messageMembership{membership: *e.membership})
		}

	case gen.MessageDownEvent:
		// The signer we watch went away (node down or application stopped).
		// Keep Nebula as it is and watch again: it, or another signer.
		if m.Event.Node != e.watched {
			return nil // one we stopped watching
		}
		e.watching = false
		e.Log().Warning("nebula enroller: lost membership updates from %s: %s", m.Event.Node, m.Reason)
		e.SendAfter(e.PID(), messageWatch{}, e.options.RetryInterval)
	}
	return nil
}

func (e *enroller) HandleEvent(message gen.MessageEvent) error {
	if m, ok := message.Message.(Membership); ok {
		e.updateMembership(m)
	}
	return nil
}

func (e *enroller) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case requestInspect:
		return e.HandleInspect(from), nil
	case requestSetUnsafe:
		if err := e.setUnsafe(r.networks); err != nil {
			return err, nil
		}
		return true, nil
	}
	return gen.ErrUnsupported, nil
}

// setUnsafe replaces the unsafe networks this node asks to be a gateway for,
// and renews the certificate right away so it carries them. A signer that
// refuses leaves the current certificate and networks in place. Before the
// first enrollment, or while one is being retried, the networks are only
// recorded: the next attempt asks for them.
func (e *enroller) setUnsafe(networks []netip.Prefix) error {
	masked := make([]netip.Prefix, 0, len(networks))
	for _, n := range networks {
		if n.IsValid() == false {
			return errors.New("nebula: SetUnsafeNetworks: invalid network")
		}
		if m := n.Masked(); slices.Contains(masked, m) == false {
			masked = append(masked, m)
		}
	}
	previous := e.options.UnsafeNetworks
	e.options.UnsafeNetworks = masked
	if e.enrolled == false || e.retrying {
		e.unsafe.set(masked)
		return nil
	}
	if sameNetworks(previous, masked) && sameNetworks(prefixesOf(e.creds.Unsafe), masked) {
		return nil
	}
	creds, signer, err := e.request()
	if err != nil {
		e.options.UnsafeNetworks = previous
		return fmt.Errorf("nebula: SetUnsafeNetworks: %w", err)
	}
	e.unsafe.set(masked)
	e.accept(signer, creds, true)
	return nil
}

// unsafeNetworks holds the unsafe networks set at run time, so the enroller
// keeps them when its supervisor restarts it.
type unsafeNetworks struct {
	mu       sync.Mutex
	isSet    bool
	networks []netip.Prefix
}

func (u *unsafeNetworks) set(networks []netip.Prefix) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.isSet = true
	u.networks = slices.Clone(networks)
}

func (u *unsafeNetworks) get() ([]netip.Prefix, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return slices.Clone(u.networks), u.isSet
}

func sameNetworks(a, b []netip.Prefix) bool {
	if len(a) != len(b) {
		return false
	}
	for _, n := range a {
		if slices.Contains(b, n.Masked()) == false {
			return false
		}
	}
	return true
}

func prefixesOf(networks []string) []netip.Prefix {
	var out []netip.Prefix
	for _, s := range networks {
		if p, err := netip.ParsePrefix(s); err == nil {
			out = append(out, p.Masked())
		}
	}
	return out
}

func (e *enroller) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return e.HandleCall(from, ref, request)
}

func (e *enroller) HandleInspect(from gen.PID, item ...string) map[string]string {
	return map[string]string{
		"signer":    string(e.signer),
		"enrolled":  fmt.Sprintf("%t", e.enrolled),
		"addr":      e.creds.Addr,
		"not_after": e.creds.NotAfter.Format(time.RFC3339),
		"watching":  fmt.Sprintf("%t", e.watching),
		"watched":   string(e.watched),
		"renew_at":  e.renewAt.Format(time.RFC3339),
		"renewals":  fmt.Sprintf("%d", e.renewals),
		"late":      fmt.Sprintf("%d", e.lateRenews),
		"failures":  fmt.Sprintf("%d", e.failures),
	}
}

func (e *enroller) Terminate(reason error) {
	if e.renewal != nil {
		e.renewal()
	}
	if e.cronJob {
		// Cron jobs belong to the node and would outlive this process.
		if err := e.Node().Cron().RemoveJob(CronJobRenewCheck); err != nil {
			e.Log().Warning("nebula enroller: remove cron job %s: %s", CronJobRenewCheck, err)
		}
	}
}

const lateRenewalGrace = time.Second

// checkRenewal renews now if the wall clock says the renewal is due but the
// timer has not fired: the host was suspended (or the VM paused) and the
// timer's clock stood still.
func (e *enroller) checkRenewal() {
	if e.enrolled == false || e.retrying || e.renewAt.IsZero() {
		return
	}
	now := e.options.now()
	// The grace keeps a check that lands as the timer fires from renewing twice.
	if now.Before(e.renewAt.Add(lateRenewalGrace)) {
		return
	}
	e.lateRenews++
	if now.After(e.creds.NotAfter) {
		e.Log().Warning("nebula enroller: certificate expired at %s and was not renewed (host suspended?), renewing now",
			e.creds.NotAfter.Format(time.RFC3339))
	} else {
		e.Log().Warning("nebula enroller: renewal was due at %s and has not happened (host suspended?), renewing now",
			e.renewAt.Format(time.RFC3339))
	}
	e.enroll(true)
}

func (e *enroller) enroll(renew bool) {
	creds, signer, err := e.request()
	if err != nil {
		e.retry(err, renew)
		return
	}
	e.accept(signer, creds, renew)
}

// request asks the signers, in order, for a certificate.
func (e *enroller) request() (Credentials, gen.Atom, error) {
	key, err := e.plane.publicKey()
	if err != nil {
		return Credentials{}, "", fmt.Errorf("public key: %w", err)
	}
	req := EnrollRequest{
		Node:      e.Node().Name(),
		PublicKey: key,
		Groups:    e.options.Groups,
		ErgoPort:  e.options.ErgoPort,
	}
	for _, n := range e.options.UnsafeNetworks {
		req.UnsafeNetworks = append(req.UnsafeNetworks, n.Masked().String())
	}

	// Prefer the signer that enrolled us; it already knows this node.
	signers := e.options.Signers
	if e.signer != "" {
		signers = append([]gen.Atom{e.signer}, signers...)
	}
	var lastErr error
	for _, s := range signers {
		v, err := e.Call(gen.ProcessID{Name: nameSigner, Node: s}, req)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", s, err)
			continue
		}
		resp, ok := v.(EnrollResponse)
		if ok == false {
			lastErr = fmt.Errorf("%s: unexpected reply %T", s, v)
			continue
		}
		if resp.Error != "" {
			lastErr = fmt.Errorf("%s: %s", s, resp.Error)
			continue
		}
		return resp.Credentials, s, nil
	}
	return Credentials{}, "", lastErr
}

func (e *enroller) accept(signer gen.Atom, creds Credentials, renew bool) {
	if e.watching && e.watched != signer {
		// Watch the signer that enrolled us: it knows us.
		e.DemonitorEvent(gen.Event{Name: MembershipEvent, Node: e.watched})
		e.watching = false
	}
	e.signer = signer
	e.enrolled = true
	e.creds = creds
	if renew {
		e.renewals++
	}
	e.Log().Info("nebula enroller: enrolled with %s as %s, valid until %s",
		signer, creds.Addr, creds.NotAfter.Format("2006-01-02 15:04"))

	e.toTunnel(messageCredentials{credentials: creds})
	e.scheduleRenewal()
	if e.watching == false {
		e.watch()
	}
}

func (e *enroller) retry(err error, renew bool) {
	e.failures++
	e.retrying = true
	e.Log().Warning("nebula enroller: enrollment failed, retrying in %s: %s", e.options.RetryInterval, err)
	e.SendAfter(e.PID(), messageEnroll{renew: renew}, e.options.RetryInterval)
}

// scheduleRenewal renews ahead of expiry: RenewBefore if set, otherwise once
// two thirds of the lifetime have passed.
func (e *enroller) scheduleRenewal() {
	if e.renewal != nil {
		e.renewal()
		e.renewal = nil
	}
	if e.creds.NotAfter.IsZero() {
		return
	}
	before := e.options.RenewBefore
	if before <= 0 {
		before = e.creds.NotAfter.Sub(e.creds.NotBefore) / 3
	}
	e.renewAt = e.creds.NotAfter.Add(-before)
	in := e.renewAt.Sub(e.options.now())
	if in < time.Second {
		in = time.Second
	}
	cancel, err := e.SendAfter(e.PID(), messageEnroll{renew: true}, in)
	if err != nil {
		e.Log().Error("nebula enroller: schedule renewal: %s", err)
		return
	}
	e.renewal = cancel
}

// watch subscribes to the issuing signer's membership event. The buffered
// latest membership comes back right away.
// watch monitors the membership event of the signer that enrolled us, or,
// if it can't be reached, of another signer: with several signers, each
// relays the leader's membership.
func (e *enroller) watch() {
	if e.watching || e.signer == "" {
		return
	}
	candidates := []gen.Atom{e.signer}
	for _, s := range e.options.Signers {
		if s != e.signer {
			candidates = append(candidates, s)
		}
	}
	var events []gen.MessageEvent
	var err error
	for _, s := range candidates {
		if events, err = e.MonitorEvent(gen.Event{Name: MembershipEvent, Node: s}); err == nil {
			e.watched = s
			break
		}
		e.Log().Debug("nebula enroller: watch %s: %s", s, err)
	}
	if err != nil {
		e.Log().Warning("nebula enroller: no signer to watch: %s", err)
		e.SendAfter(e.PID(), messageWatch{}, e.options.RetryInterval)
		return
	}
	e.watching = true
	if len(events) > 0 {
		if m, ok := events[len(events)-1].Message.(Membership); ok {
			e.updateMembership(m)
		}
	}
}

func (e *enroller) updateMembership(m Membership) {
	e.membership = &m
	e.toTunnel(messageMembership{membership: m})

	// The signer rotated its CA: get a certificate from the new one now,
	// rather than at the next renewal. The trust bundle above already holds
	// both CAs, so peers accept either certificate meanwhile.
	if e.enrolled && e.retrying == false && m.Signing != "" {
		if issuer := certIssuer(e.creds.Cert); issuer != "" && issuer != m.Signing {
			e.Log().Info("nebula enroller: %s signs with a new ca, renewing", e.signer)
			e.enroll(true)
		}
	}
}

// certIssuer is the fingerprint of the CA that signed a certificate.
func certIssuer(certPEM []byte) string {
	c, _, err := cert.UnmarshalCertificateFromPEM(certPEM)
	if err != nil {
		return ""
	}
	return c.Issuer()
}

func (e *enroller) toTunnel(message any) {
	if err := e.Send(nameTunnel, message); err != nil {
		// The tunnel is restarting; it asks for this again once it is up.
		e.Log().Warning("nebula enroller: hand %T to tunnel: %s", message, err)
	}
}
