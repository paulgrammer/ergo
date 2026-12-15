package nebula

import (
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

// CreateApp returns an ApplicationBehavior that runs Nebula inside the node,
// optionally as a signer issuing certificates to the cluster and/or enrolled
// with one, publishes its state as a node event and routes Ergo traffic to
// peers over it.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &nebulaApp{options: applyDefaults(options)}
}

type nebulaApp struct {
	app.Application
	options Options
}

func (a *nebulaApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	if a.options.hasPKI() {
		// Report a broken PKI now, not as a tunnel actor failing to start.
		if _, _, err := (&engine{options: a.options}).loadPKI(); err != nil {
			return gen.ApplicationSpec{}, err
		}
	}

	env := map[gen.Env]any{
		"options": a.options,
	}

	return gen.ApplicationSpec{
		Name:        Name,
		Description: "Nebula mesh network",
		Version:     Version,
		// Nebula is infrastructure: if it cannot be kept up the node is not
		// useful, so fail it and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  env,
		// Lookup and enrollment call actors on remote nodes, and members
		// subscribe to the signer's membership event. ApplicationLoad runs
		// before any of this application's processes spawn.
		Network: gen.ApplicationNetwork{
			RegisterTypes: networkTypes(),
		},
		Group: []gen.ApplicationMemberSpec{
			{
				Name:    nameSup,
				Factory: factoryNebulaSup,
			},
		},
	}, nil
}
