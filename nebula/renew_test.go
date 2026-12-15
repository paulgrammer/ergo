package nebula

import (
	"net/netip"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo/gen"
)

// jumpClock is a wall clock that can be moved ahead, as it is for a host
// waking up from suspend: the wall clock jumped, the timers' clock did not.
type jumpClock struct {
	ahead atomic.Int64
}

func (c *jumpClock) now() time.Time       { return time.Now().Add(time.Duration(c.ahead.Load())) }
func (c *jumpClock) jump(d time.Duration) { c.ahead.Store(int64(d)) }

// selfSigned is a single node that is its own signer, with an hour-long
// certificate: its renewal timer is far away, so only the check can renew it.
func selfSigned(f *fakePlane, clock *jumpClock, e Enrollment) Options {
	e.Signers = []gen.Atom{"nebula-test@localhost"}
	e.now = clock.now
	o := Options{
		Authority:  &AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24"), CertTTL: time.Hour},
		Enrollment: &e,
	}
	f.install(&o)
	return o
}

// A renewal the timer missed - the host slept through it - is caught by the
// periodic wall-clock check and done right away.
func TestRenewal_IntervalCheckCatchesLateTimer(t *testing.T) {
	f, clock := newFakePlane(), &jumpClock{}
	startNode(t, selfSigned(f, clock, Enrollment{RenewCheckInterval: 50 * time.Millisecond}))
	eventually(t, "enrollment", func() bool { return f.appliedCount() == 1 })

	// Still well inside the certificate's life: nothing to do.
	time.Sleep(200 * time.Millisecond)
	if n := f.appliedCount(); n != 1 {
		t.Fatalf("renewed %d times before it was due", n-1)
	}

	clock.jump(50 * time.Minute) // past the renewal point
	eventually(t, "late renewal", func() bool { return f.appliedCount() >= 2 })

	// The signer issues from the real clock, so put the member's clock back
	// in step with it: the fresh certificate is then not due, and the checks
	// stop renewing.
	clock.jump(0)
	time.Sleep(150 * time.Millisecond)
	settled := f.appliedCount()
	time.Sleep(300 * time.Millisecond)
	if n := f.appliedCount(); n != settled {
		t.Errorf("still renewing with a fresh certificate: %d -> %d", settled, n)
	}
	if starts, _, _ := f.counts(); starts != 1 {
		t.Errorf("data plane started %d times, want 1 (renewal reloads in place)", starts)
	}
}

// With RenewCheckSpec the check is a node cron job: registered with the node,
// acting on MessageCron, and removed with the application.
func TestRenewal_CronCheck(t *testing.T) {
	f, clock := newFakePlane(), &jumpClock{}
	node := startNode(t, selfSigned(f, clock, Enrollment{RenewCheckSpec: "*/5 * * * *"}))
	eventually(t, "enrollment", func() bool { return f.appliedCount() == 1 })

	hasJob := func() bool {
		return slices.ContainsFunc(node.Cron().Info().Jobs, func(j gen.CronJobInfo) bool {
			return j.Name == CronJobRenewCheck
		})
	}
	if hasJob() == false {
		t.Fatalf("cron job %s not registered", CronJobRenewCheck)
	}

	// What the cron delivers when the job runs.
	tick := gen.MessageCron{Node: node.Name(), Job: CronJobRenewCheck, Time: time.Now()}
	node.Send(nameEnroller, tick)
	time.Sleep(100 * time.Millisecond)
	if n := f.appliedCount(); n != 1 {
		t.Fatalf("cron check renewed before it was due")
	}
	clock.jump(50 * time.Minute)
	node.Send(nameEnroller, tick)
	eventually(t, "late renewal from the cron check", func() bool { return f.appliedCount() == 2 })

	if err := node.ApplicationStop(Name); err != nil {
		t.Fatal(err)
	}
	if hasJob() {
		t.Error("cron job outlived the application")
	}
}

// A bad schedule is a configuration error the node reports at start.
func TestRenewal_BadCronSpecFailsStart(t *testing.T) {
	f, clock := newFakePlane(), &jumpClock{}
	o := selfSigned(f, clock, Enrollment{RenewCheckSpec: "not a schedule"})
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(o)}}
	nopt.Log.Level = gen.LogLevelDisabled
	nopt.Network.Mode = gen.NetworkModeDisabled
	node, err := ergoStart("nebula-badcron@localhost", nopt)
	if err == nil {
		node.Stop()
		t.Fatal("started with an invalid cron spec")
	}
}

// A signer that lost its leases may give a renewing node a new address.
// Nebula can't take that in place, so the data plane is replaced - and the
// node comes back up on the new address instead of falling off the network.
func TestRenewal_NewAddressRestartsDataPlane(t *testing.T) {
	f, clock := newFakePlane(), &jumpClock{}
	node := startNode(t, selfSigned(f, clock, Enrollment{}))
	eventually(t, "enrollment", func() bool { return f.appliedCount() == 1 })
	_, events := spawnProbe(t, node)
	if info := next(t, events).(Info); info.State != StateUp {
		t.Fatalf("not up: %+v", info)
	}

	f.mu.Lock()
	creds := f.applied[0]
	f.mu.Unlock()
	creds.Addr = "100.64.0.77/24"
	node.Send(nameTunnel, messageCredentials{credentials: creds})

	if down, ok := next(t, events).(MessageDown); ok == false {
		t.Fatalf("want MessageDown, got %#v", down)
	}
	up, ok := next(t, events).(MessageUp)
	if ok == false || len(up.Info.Addrs) != 1 || up.Info.Addrs[0] != "100.64.0.77/24" {
		t.Fatalf("want MessageUp on the new address, got %#v", up)
	}
	if starts, stops, _ := f.counts(); starts != 2 || stops != 1 {
		t.Errorf("starts %d stops %d, want 2 and 1", starts, stops)
	}
	// The stopped plane's exit is not taken for a crash: the tunnel keeps
	// running, and isn't restarted by its supervisor.
	time.Sleep(200 * time.Millisecond)
	if starts, _, _ := f.counts(); starts != 2 {
		t.Errorf("started %d times", starts)
	}
}
