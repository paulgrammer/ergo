package exec

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
)

// CreateApp returns an ApplicationBehavior that runs commands and shells on
// this node for processes here and on the nodes its Options allow.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &execApp{options: applyDefaults(options)}
}

type execApp struct {
	app.Application
	options Options
}

func (a *execApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "commands and shells for other nodes",
		Version:     Version,
		Mode:        gen.ApplicationModeTransient,
		Env:         map[gen.Env]any{"options": a.options},
		// The callers' nodes register the same types: they start the
		// application too, with no commands.
		Network: gen.ApplicationNetwork{RegisterTypes: networkTypes()},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factorySup},
		},
	}
	if a.options.Radar {
		spec.Depends.Applications = append(spec.Depends.Applications, "radar")
	}
	if a.options.Containers {
		spec.Depends.Applications = append(spec.Depends.Applications, cri.Name)
	}
	return spec, nil
}

type execSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &execSup{}
}

func (s *execSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, _ := s.Env("options")
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, errNoOptions
	}
	return act.SupervisorSpec{
		Type: act.SupervisorTypeOneForOne,
		Restart: act.SupervisorRestart{
			Strategy:  act.SupervisorStrategyTransient,
			Intensity: 5,
			Period:    10,
		},
		Children: []act.SupervisorChildSpec{
			{Name: nameManager, Factory: factoryManager, Args: []any{options}},
		},
	}, nil
}
