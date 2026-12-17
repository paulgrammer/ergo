package tailscale

import (
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

// CreateApp returns an ApplicationBehavior that runs Tailscale inside the
// node, publishes its state as a node event, finds the other Ergo nodes on
// the tailnet and routes Ergo traffic to them over it.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &tailscaleApp{options: applyDefaults(options)}
}

type tailscaleApp struct {
	app.Application
	options Options
}

func (a *tailscaleApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}

	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "Tailscale network",
		Version:     Version,
		// Tailscale is infrastructure: if it cannot be kept up the node is not
		// useful, so fail it and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// Lookup asks remote nodes, and PeerSet goes to remote subscribers.
		Network: gen.ApplicationNetwork{
			RegisterTypes: networkTypes(),
		},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factoryTailscaleSup},
		},
	}
	if a.options.Radar {
		// The reporter registers its signal and metrics as it starts.
		spec.Depends.Applications = append(spec.Depends.Applications, "radar")
	}
	return spec, nil
}
