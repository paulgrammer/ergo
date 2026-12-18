package cri

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

// CreateApp returns an ApplicationBehavior that makes the node a small
// kubelet: it talks to a container runtime (containerd, CRI-O) over the
// Kubernetes CRI, runs pods and keeps them running, and lets actors, on
// this node or others, run pods, run commands in them and read their logs.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &criApp{options: applyDefaults(options)}
}

type criApp struct {
	app.Application
	options Options
}

func (a *criApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "CRI pods",
		Version:     Version,
		// Pods are what the node is for: if the actors can't be kept up, stop
		// the node and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// RunOn, ExecSyncOn and the other ...On functions reach other nodes.
		Network: gen.ApplicationNetwork{RegisterTypes: networkTypes()},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factorySup},
		},
	}
	if a.options.Radar {
		// The reporter registers its signals and metrics as it starts.
		spec.Depends.Applications = append(spec.Depends.Applications, "radar")
	}
	return spec, nil
}

type criSup struct {
	act.Supervisor
	client *client
}

func factorySup() gen.ProcessBehavior {
	return &criSup{}
}

func (s *criSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, _ := s.Env("options")
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, errNoOptions
	}
	c, err := newClient(options.Endpoint)
	if err != nil {
		return act.SupervisorSpec{}, err
	}
	s.client = c
	// The pods actor first: it publishes the events, the runtime's too.
	children := []act.SupervisorChildSpec{
		{Name: namePods, Factory: factoryPods, Args: []any{options, c}},
		{Name: nameRuntime, Factory: factoryRuntime, Args: []any{options, c}},
	}
	if options.Radar {
		children = append(children, act.SupervisorChildSpec{Name: nameRadar, Factory: factoryReporter, Args: []any{options, c}})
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

func (s *criSup) Terminate(reason error) {
	if s.client == nil {
		return
	}
	if err := s.client.close(); err != nil {
		s.Log().Debug("cri: close the runtime connection: %s", err)
	}
}
