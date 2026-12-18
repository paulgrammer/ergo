package csi

import (
	"ergo.services/ergo/act"
	"ergo.services/ergo/app"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
)

// CreateApp returns an ApplicationBehavior that makes the node a CSI
// container orchestrator: it talks to CSI plugins over their unix sockets,
// keeps a registry of volumes on the controller node, and mounts volumes on
// the nodes that ask, on this node or others.
func CreateApp(options Options) gen.ApplicationBehavior {
	return &csiApp{options: applyDefaults(options)}
}

type csiApp struct {
	app.Application
	options Options
}

func (a *csiApp) Load(args ...any) (gen.ApplicationSpec, error) {
	if err := validate(a.options); err != nil {
		return gen.ApplicationSpec{}, err
	}
	spec := gen.ApplicationSpec{
		Name:        Name,
		Description: "CSI volumes",
		Version:     Version,
		// Volumes are what the node is for: if the actors can't be kept up,
		// stop the node and let the orchestrator restart it.
		Mode: gen.ApplicationModePermanent,
		Env:  map[gen.Env]any{"options": a.options},
		// Nodes claim volumes from the controller node, and MountOn and the
		// volume functions reach other nodes.
		Network: gen.ApplicationNetwork{RegisterTypes: networkTypes()},
		Group: []gen.ApplicationMemberSpec{
			{Name: nameSup, Factory: factorySup},
		},
	}
	if hasImage(a.options.Plugins) {
		// The plugins with an Image run in pods of the cri application.
		spec.Depends.Applications = append(spec.Depends.Applications, cri.Name)
	}
	if a.options.Radar {
		// The reporter registers its signals and metrics as it starts.
		spec.Depends.Applications = append(spec.Depends.Applications, "radar")
	}
	return spec, nil
}

type csiSup struct {
	act.Supervisor
}

func factorySup() gen.ProcessBehavior {
	return &csiSup{}
}

func (s *csiSup) Init(args ...any) (act.SupervisorSpec, error) {
	v, _ := s.Env("options")
	options, ok := v.(Options)
	if ok == false {
		return act.SupervisorSpec{}, errNoOptions
	}
	store := options.Store
	if store == nil {
		fs, err := NewFileStore(options.StateDir)
		if err != nil {
			return act.SupervisorSpec{}, err
		}
		store = fs
	}
	h := newHub()

	// The node actor first: it publishes the events, the plugins' too.
	children := []act.SupervisorChildSpec{
		{Name: nameNode, Factory: factoryNode, Args: []any{options, h, store}},
	}
	for _, p := range options.Plugins {
		children = append(children, act.SupervisorChildSpec{Name: pluginProcess(p.Name), Factory: factoryPlugin, Args: []any{options, p, h}})
	}
	if options.Controller == "" || options.Controller == s.Node().Name() {
		children = append(children, act.SupervisorChildSpec{Name: nameController, Factory: factoryController, Args: []any{options, h, store}})
	}
	if options.Radar {
		children = append(children, act.SupervisorChildSpec{Name: nameRadar, Factory: factoryReporter, Args: []any{options, h}})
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
