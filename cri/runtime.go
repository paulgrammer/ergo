package cri

import (
	"context"
	"fmt"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func factoryRuntime() gen.ProcessBehavior {
	return &runtimeActor{}
}

type messageCheck struct{}

type messageChecked struct {
	info RuntimeInfo
}

// messageRuntime tells the pods actor that the runtime came up or went
// down, to publish it and, when it came up, to find its pods.
type messageRuntime struct {
	info RuntimeInfo
}

// runtimeActor checks the runtime every RetryInterval: its version, and its
// status conditions.
type runtimeActor struct {
	act.Actor
	options  Options
	client   *client
	checking bool
}

func (a *runtimeActor) Init(args ...any) error {
	a.options, a.client = args[0].(Options), args[1].(*client)
	a.client.acquire()
	if err := a.Send(a.PID(), messageCheck{}); err != nil {
		return err
	}
	return nil
}

func (a *runtimeActor) Terminate(reason error) {
	if err := a.client.release(); err != nil {
		a.Log().Debug("cri: close the runtime connection: %s", err)
	}
}

func (a *runtimeActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageCheck:
		if a.checking {
			return nil
		}
		a.checking = true
		c, timeout, endpoint := a.client, a.options.CallTimeout, a.options.Endpoint
		node, pid := a.Node(), a.PID()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			info := checkRuntime(ctx, c.runtime)
			info.Endpoint = endpoint
			if err := node.Send(pid, messageChecked{info: info}); err != nil {
				node.Log().Debug("cri: hand the runtime check back: %s", err)
			}
		}()

	case messageChecked:
		a.checking = false
		a.checked(m.info)
		if _, err := a.SendAfter(a.PID(), messageCheck{}, a.options.RetryInterval); err != nil {
			a.Log().Debug("cri: schedule a runtime check: %s", err)
		}
	}
	return nil
}

func (a *runtimeActor) checked(info RuntimeInfo) {
	was := a.client.getInfo()
	changed := info.Up != was.Up || was.Error == errNotProbed
	info.Since = was.Since
	if changed {
		info.Since = time.Now()
		if info.Up {
			a.Log().Info("cri: runtime %s %s is up (%s)", info.Name, info.Version, a.options.Endpoint)
		} else {
			a.Log().Warning("cri: runtime at %s is down: %s", a.options.Endpoint, info.Error)
		}
	}
	// The client first: the pods actor reads it when it hears.
	a.client.setInfo(info)
	if changed {
		if err := a.Send(namePods, messageRuntime{info: a.client.getInfo()}); err != nil {
			a.Log().Debug("cri: tell the pods actor: %s", err)
		}
	}
}

func (a *runtimeActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	if _, ok := request.(requestRuntime); ok {
		return reply{Runtime: a.client.getInfo()}, nil
	}
	return nil, nil
}

// checkRuntime asks the runtime who it is and whether it is ready.
func checkRuntime(ctx context.Context, rt runtimeapi.RuntimeServiceClient) RuntimeInfo {
	var info RuntimeInfo
	v, err := rt.Version(ctx, &runtimeapi.VersionRequest{})
	if err != nil {
		info.Error = fmt.Sprintf("version: %s", err)
		return info
	}
	info.Name, info.Version, info.APIVersion = v.GetRuntimeName(), v.GetRuntimeVersion(), v.GetRuntimeApiVersion()
	s, err := rt.Status(ctx, &runtimeapi.StatusRequest{})
	if err != nil {
		info.Error = fmt.Sprintf("status: %s", err)
		return info
	}
	ready := false
	for _, c := range s.GetStatus().GetConditions() {
		info.Conditions = append(info.Conditions, Condition{Type: c.GetType(), Status: c.GetStatus(), Reason: c.GetReason(), Message: c.GetMessage()})
		if c.GetType() == runtimeapi.RuntimeReady {
			ready = c.GetStatus()
			if ready == false {
				info.Error = "not ready: " + c.GetReason()
				if c.GetMessage() != "" {
					info.Error += " (" + c.GetMessage() + ")"
				}
			}
		}
	}
	if ready == false && info.Error == "" {
		info.Error = "no RuntimeReady condition"
	}
	info.Up = ready
	return info
}
