package raft

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

// CreateApp returns an ApplicationBehavior that runs raft groups on the node:
// logs replicated to a majority of nodes, applied in the same order to a
// state machine on each - one you supply, or the built-in key-value store.
// Each group is an actor, "raft_<group>", on every node in it; they talk
// over Ergo.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &raftApp{options: applyDefaults(options)}
}

type raftApp struct {
	app.Application
	options Options
}

func (a *raftApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "raft groups",
		Version:     Version,
		// The groups hold the node's replicated state: if they can't be kept
		// up, stop the node and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// The group actors talk to each other across nodes.
		Network: gen.ApplicationNetwork{RegisterTypes: NetworkTypes()},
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

type raftSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &raftSup{}
}

func (s *raftSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, _ := s.Env("options")
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, errNoOptions
	}
	var children []act.SupervisorChildSpec
	for _, g := range options.Groups {
		children = append(children, act.SupervisorChildSpec{
			Name: processName(g.Name), Factory: factoryNode, Args: []any{options, g},
		})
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
