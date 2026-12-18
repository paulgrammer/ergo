package cni

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/raft"
)

// CreateApp returns an ApplicationBehavior that makes the Ergo cluster the
// pod network of its nodes: each node gets a pod subnet of its own from a
// raft group, a CNI configuration that gives its pods addresses from it,
// and a route to it from every other node over nebula or tailscale. Pods on
// any two nodes reach each other by address.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &cniApp{options: applyDefaults(options)}
}

type cniApp struct {
	app.Application
	options Options
}

func (a *cniApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "pod network",
		Version:     Version,
		// Pods can't reach each other without it: if the actors can't be
		// kept up, stop the node and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// SubnetOn and GetInfoOn ask other nodes.
		Network: gen.ApplicationNetwork{RegisterTypes: networkTypes()},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factorySup},
		},
	}
	spec.Depends.Applications = append(spec.Depends.Applications, raft.Name)
	if dep := backendOf(a.options).application(); dep != "" {
		spec.Depends.Applications = append(spec.Depends.Applications, dep)
	}
	if a.options.Radar {
		// The reporter registers its signal and metrics as it starts.
		spec.Depends.Applications = append(spec.Depends.Applications, "radar")
	}
	return spec, nil
}

type cniSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &cniSup{}
}

func (s *cniSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, _ := s.Env("options")
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, errNoOptions
	}
	// The lease actor first: it owns the event, and hands the network
	// actor the lease.
	children := []act.SupervisorChildSpec{
		{Name: nameLease, Factory: factoryLease, Args: []any{options}},
		{Name: nameNet, Factory: factoryNet, Args: []any{options}},
	}
	if options.Radar {
		children = append(children, act.SupervisorChildSpec{Name: nameRadar, Factory: factoryReporter, Args: []any{options}})
	}
	return act.SupervisorSpec{
		Type: act.SupervisorTypeOneForOne,
		Restart: act.SupervisorRestart{
			Strategy:  act.SupervisorStrategyTransient,
			Intensity: 5,
			Period:    10,
		},
		Children: children,
	}, nil
}
