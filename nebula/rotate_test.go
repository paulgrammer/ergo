package nebula

import (
	"bytes"
	"net/netip"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/slackhq/nebula/cert"
)

func trustCount(trust []byte) int {
	return bytes.Count(trust, []byte("BEGIN NEBULA"))
}

func enrollWithNewKey(t *testing.T, a *authority, node gen.Atom) Credentials {
	t.Helper()
	pub, _, err := NewHostKey()
	if err != nil {
		t.Fatal(err)
	}
	creds, err := a.Enroll(EnrollRequest{Node: node, PublicKey: pub})
	if err != nil {
		t.Fatal(err)
	}
	return creds
}

// The rotation steps, driven by the clock: stage, promote, and retire only
// once no certificate from the old CA is left and Stage has passed since the
// promotion.
func TestRotation_Steps(t *testing.T) {
	store := NewMemoryStore()
	a, err := newAuthority(AuthorityOptions{
		Network: netip.MustParsePrefix("100.64.0.0/24"), Store: store, CAName: "test",
		CATTL: time.Hour, CertTTL: time.Hour,
		Rotation: &CARotation{Before: 30 * time.Minute, Stage: 5 * time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	first := a.Membership().Signing
	old := enrollWithNewKey(t, a, "m1@host")

	step := func(at time.Duration, want string) {
		t.Helper()
		got, err := a.rotate(now.Add(at))
		if err != nil || got != want {
			t.Fatalf("at %s: step %q (%v), want %q", at, got, err, want)
		}
	}
	step(0, "")
	step(31*time.Minute, rotateStaged)
	if m := a.Membership(); trustCount(m.Trust) != 2 || m.Signing != first {
		t.Fatalf("staged: %d CAs trusted, signing changed: %t", trustCount(m.Trust), m.Signing != first)
	}
	step(32*time.Minute, "") // staged, not due yet
	step(37*time.Minute, rotatePromoted)
	second := a.Membership().Signing
	if second == first {
		t.Fatal("signing CA unchanged after promotion")
	}
	step(38*time.Minute, "") // m1 still holds a certificate from the first CA

	renewed := enrollWithNewKey(t, a, "m1@host")
	c, _, err := cert.UnmarshalCertificateFromPEM(renewed.Cert)
	if err != nil || c.Issuer() != second {
		t.Fatalf("renewed certificate not from the new CA: %v", err)
	}
	if old.Addr != renewed.Addr {
		t.Errorf("address changed across the rotation: %s -> %s", old.Addr, renewed.Addr)
	}
	step(39*time.Minute, "") // nothing from the first CA, but Stage hasn't passed since the promotion
	step(42*time.Minute, rotateRetired)
	if m := a.Membership(); trustCount(m.Trust) != 1 || m.Signing != second {
		t.Fatalf("retired: %d CAs trusted", trustCount(m.Trust))
	}

	// The store has it all: a restarted signer carries on with the new CA.
	again, err := newAuthority(AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24"), Store: store})
	if err != nil || again.Membership().Signing != second {
		t.Fatalf("restarted signer: %v", err)
	}
}

// A certificate nobody renews keeps the old CA until it expires.
func TestRotation_RetireWaitsForExpiry(t *testing.T) {
	a, err := newAuthority(AuthorityOptions{
		Network: netip.MustParsePrefix("100.64.0.0/24"), Store: NewMemoryStore(), CAName: "test", CATTL: time.Hour, CertTTL: 10 * time.Minute,
		Rotation: &CARotation{Before: 30 * time.Minute, Stage: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	enrollWithNewKey(t, a, "gone@host") // never renews
	for _, at := range []time.Duration{31 * time.Minute, 33 * time.Minute} {
		if _, err := a.rotate(now.Add(at)); err != nil {
			t.Fatal(err)
		}
	}
	// Its certificate expired at 10 minutes: nothing holds the old CA.
	if step, _ := a.rotate(now.Add(34 * time.Minute)); step != rotateRetired {
		t.Fatalf("step %q, want retired", step)
	}
}

func TestRotation_Validation(t *testing.T) {
	base := func(r CARotation) Options {
		return applyDefaults(Options{
			Authority:  &AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24"), CATTL: time.Hour, CertTTL: 10 * time.Minute, Rotation: &r},
			Enrollment: &Enrollment{Signers: []gen.Atom{"s@h"}},
		})
	}
	for name, c := range map[string]struct {
		r    CARotation
		want string
	}{
		"ok":               {CARotation{Before: 30 * time.Minute, Stage: time.Minute}, ""},
		"no time to renew": {CARotation{Before: 10 * time.Minute, Stage: time.Minute}, "more than"},
		"past the CA life": {CARotation{Before: 2 * time.Hour, Stage: time.Minute}, "less than CATTL"},
	} {
		err := validate(base(c.r))
		if (c.want == "") != (err == nil) || (err != nil && strings.Contains(err.Error(), c.want) == false) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if o := applyDefaults(Options{Authority: &AuthorityOptions{Rotation: &CARotation{}}}); o.Authority.Rotation.Before != DefaultRotateBefore ||
		o.Authority.Rotation.Stage != DefaultRotateStage || o.Authority.Rotation.CheckInterval != DefaultRotateCheckInterval {
		t.Errorf("defaults: %+v", o.Authority.Rotation)
	}
}

// End to end on a node: the member is moved to the new CA and the old one
// leaves its trust bundle, all applied in place - the data plane never
// restarts.
func TestRotation_MemberFollows(t *testing.T) {
	f := newFakePlane()
	o := Options{
		Authority: &AuthorityOptions{
			Network: netip.MustParsePrefix("100.64.0.0/24"), CATTL: 10 * time.Second, CertTTL: 7 * time.Second,
			Rotation: &CARotation{Before: 7500 * time.Millisecond, Stage: 300 * time.Millisecond, CheckInterval: 50 * time.Millisecond},
		},
		// A long renewal: only the rotation makes the member renew early.
		Enrollment: &Enrollment{Signers: []gen.Atom{"nebula-test@localhost"}, RenewBefore: 100 * time.Millisecond},
	}
	f.install(&o)
	start := time.Now()
	startNode(t, o)

	var firstIssuer string
	eventually(t, "enrollment", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.applied) == 0 {
			return false
		}
		firstIssuer = certIssuer(f.applied[0].Cert)
		return true
	})
	// The rotation stages at about 2.5s (a 10s CA, 7.5s before expiry) and
	// promotes 0.3s later; the member's own renewal is due only at 6.9s.
	eventually(t, "member on the new CA, old CA retired", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		last := f.applied[len(f.applied)-1]
		return certIssuer(last.Cert) != firstIssuer && trustCount(last.Trust) == 1
	})
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("moved to the new CA after %s: by its own renewal, not by the rotation", took)
	}
	if starts, _, _ := f.counts(); starts != 1 {
		t.Errorf("data plane started %d times, want 1: rotation applies in place", starts)
	}
}
