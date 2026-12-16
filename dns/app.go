package dns

import (
	"errors"

	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

var errNoOptions = errors.New("dns: missing options in the application env")

// CreateApp returns an ApplicationBehavior that serves DNS for the cluster:
// nodes, applications and services from the registrar (and an overlay
// network), so programs that don't speak Ergo can find them.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &dnsApp{options: applyDefaults(options)}
}

type dnsApp struct {
	app.Application
	options Options
}

func (a *dnsApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "DNS for the cluster",
		Version:     Version,
		Mode:        gen.ApplicationModeTransient,
		Env:         map[gen.Env]any{"options": a.options},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factorySup},
		},
	}
	if a.options.Radar {
		spec.Depends.Applications = append(spec.Depends.Applications, "radar")
	}
	return spec, nil
}

type dnsSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &dnsSup{}
}

func (s *dnsSup) Init(args ...any) (act.SupervisorSpec, error) {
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
			{Name: nameZone, Factory: factoryZone, Args: []any{options}},
		},
	}, nil
}
