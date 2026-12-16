package rclone

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

// CreateApp returns an ApplicationBehavior that mounts rclone remotes on the
// node - rclone as a library, with its config in memory - keeps them mounted,
// and lets actors, on this node or others, mount and unmount at run time.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &rcloneApp{options: applyDefaults(options)}
}

type rcloneApp struct {
	app.Application
	options Options
}

func (a *rcloneApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "rclone mounts",
		Version:     Version,
		// Mounts are what the node is for: if the mounter can't be kept up,
		// stop the node and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// MountOn, UnmountOn and ListOn call the mounter on other nodes.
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

type rcloneSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &rcloneSup{}
}

func (s *rcloneSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, _ := s.Env("options")
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, errNoOptions
	}
	children := []act.SupervisorChildSpec{
		{Name: nameMounter, Factory: factoryMounter, Args: []any{options}},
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
