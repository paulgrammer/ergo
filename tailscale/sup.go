package tailscale

import (
	"fmt"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

type tailscaleSup struct {
	act.Supervisor
}

func factoryTailscaleSup() gen.ProcessBehavior {
	return &tailscaleSup{}
}

func (s *tailscaleSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, exist := s.Env("options")
	if exist == false {
		return act.SupervisorSpec{}, fmt.Errorf("tailscale: missing 'options' in env")
	}
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, fmt.Errorf("tailscale: 'options' is not tailscale.Options")
	}
	options = options.forNode(s.Node().Name())
	if err := validate(options); err != nil {
		return act.SupervisorSpec{}, err
	}

	// One data plane for the life of the application: a restarted node actor
	// starts it again, with the same state.
	p := options.newPlane(options)

	// The node actor first: the router asks it for the state as it starts.
	children := []act.SupervisorChildSpec{
		{Name: nameNode, Factory: factoryNode, Args: []any{options, p}},
		{Name: nameRouter, Factory: factoryRouter, Args: []any{options, p}},
	}
	if options.Radar {
		children = append(children, act.SupervisorChildSpec{
			Name:    nameRadar,
			Factory: factoryReporter,
			Args:    []any{options},
		})
	}

	spec := act.SupervisorSpec{
		Type: act.SupervisorTypeOneForOne,
		// A data plane that goes away makes the node actor return an error; the
		// supervisor restarts it, which starts Tailscale again. If that keeps
		// failing the restart intensity is exhausted and, the application being
		// permanent, the node stops. Failing to log in is not such a failure:
		// the node actor retries that itself.
		Restart: act.SupervisorRestart{
			Strategy:  act.SupervisorStrategyTransient,
			Intensity: 5,
			Period:    10,
		},
		Children: children,
	}
	return spec, nil
}
