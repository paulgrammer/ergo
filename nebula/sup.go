package nebula

import (
	"fmt"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

type nebulaSup struct {
	act.Supervisor
}

func factoryNebulaSup() gen.ProcessBehavior {
	return &nebulaSup{}
}

func (s *nebulaSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, exist := s.Env("options")
	if exist == false {
		return act.SupervisorSpec{}, fmt.Errorf("nebula: missing 'options' in env")
	}
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, fmt.Errorf("nebula: 'options' is not nebula.Options")
	}
	if err := validate(options); err != nil {
		return act.SupervisorSpec{}, err
	}

	// One data plane for the life of the application: a restarted tunnel actor
	// starts it again, and the enroller keeps the key it generated.
	p := options.newPlane(options)
	// The unsafe networks SetUnsafeNetworks sets outlive a restarted enroller.
	unsafe := &unsafeNetworks{}

	// The signer comes first, so a node that enrolls with itself finds it. The
	// tunnel comes before the enroller, so credentials have somewhere to go.
	var children []act.SupervisorChildSpec
	if options.Authority != nil {
		children = append(children, act.SupervisorChildSpec{
			Name:    nameSigner,
			Factory: factorySigner,
			Args:    []any{*options.Authority},
		})
		if len(options.Authority.Signers) > 1 {
			// After the signer, which it tells what it decided.
			children = append(children, act.SupervisorChildSpec{
				Name:    nameElection,
				Factory: factoryElection,
				Args:    []any{*options.Authority},
			})
		}
	}
	children = append(children, act.SupervisorChildSpec{
		Name:    nameTunnel,
		Factory: factoryTunnel,
		Args:    []any{options, p},
	})
	if options.Enrollment != nil {
		children = append(children, act.SupervisorChildSpec{
			Name:    nameEnroller,
			Factory: factoryEnroller,
			Args:    []any{*options.Enrollment, p, unsafe},
		})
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
		// A data plane that exits makes the tunnel actor return an error; the
		// supervisor restarts it, which starts Nebula again. If that keeps
		// failing the restart intensity is exhausted and, the application being
		// permanent, the node stops.
		Restart: act.SupervisorRestart{
			Strategy:  act.SupervisorStrategyTransient,
			Intensity: 5,
			Period:    10,
		},
		Children: children,
	}
	return spec, nil
}
