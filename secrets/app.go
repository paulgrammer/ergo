package secrets

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
)

// CreateApp returns an ApplicationBehavior that keeps secrets from Vault,
// OpenBao, a cloud secret manager or an encrypted file current on this node,
// and serves them to processes here and on the nodes each secret's Access
// allows. The backend credentials never leave the node.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &secretsApp{options: applyDefaults(options)}
}

type secretsApp struct {
	app.Application
	options Options
}

func (a *secretsApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	return gen.ApplicationSpec{
		Name:        Name,
		Description: "secrets from Vault, OpenBao, cloud secret managers and encrypted files",
		Version:     Version,
		// The processes that need the secrets can't work without them.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// Get and List reach the keeper on other nodes.
		Network: gen.ApplicationNetwork{RegisterTypes: networkTypes()},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factorySup},
		},
	}, nil
}

type secretsSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &secretsSup{}
}

func (s *secretsSup) Init(args ...any) (act.SupervisorSpec, error) {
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
			{Name: nameKeeper, Factory: factoryKeeper, Args: []any{options}},
		},
	}, nil
}
