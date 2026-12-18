package cri

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"ergo.services/ergo/gen"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// The functions here make the runtime calls of the pods actor. They run in
// goroutines and touch nothing of the actor's.

// LabelSpec is set on each sandbox to a hash of the pod's spec: a pod in
// Options.Pods is adopted after a restart only if its spec didn't change.
const LabelSpec = "ergo.services/spec"

func specHash(p Pod) string {
	b, err := json.Marshal(p)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// caller makes runtime calls, each bounded by the call timeout.
type caller struct {
	client  *client
	options Options
	node    gen.Atom
}

func (c caller) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), c.options.CallTimeout)
}

func notFound(err error) bool {
	return status.Code(err) == codes.NotFound
}

// startResult is what starting a pod made.
type startResult struct {
	sandboxID string
	ip        string
	ids       []string // by container, in the spec's order
	err       error
}

// startPod pulls the images the pod needs, creates its sandbox, and creates
// and starts its containers. What it made is removed if a step fails.
func (c caller) startPod(p Pod, uid string, attempt uint32) startResult {
	for _, ctr := range p.Containers {
		if err := c.ensureImage(ctr); err != nil {
			return startResult{err: err}
		}
	}
	cfg := sandboxConfig(c.options, c.node, p, uid, attempt)
	cfg.Labels[LabelSpec] = specHash(p)
	// The runtime writes the logs there; the kubelet makes the directory
	// itself, so a runtime may expect it. It fails harmlessly if the
	// runtime is out of reach of the node's file system.
	_ = os.MkdirAll(cfg.LogDirectory, 0o755)

	ctx, cancel := c.ctx()
	resp, err := c.client.runtime.RunPodSandbox(ctx, &runtimeapi.RunPodSandboxRequest{Config: cfg})
	cancel()
	if err != nil {
		return startResult{err: fmt.Errorf("cri: pod %s: run the sandbox: %w", p.Name, err)}
	}
	out := startResult{sandboxID: resp.GetPodSandboxId()}
	ctx, cancel = c.ctx()
	if st, err := c.client.runtime.PodSandboxStatus(ctx, &runtimeapi.PodSandboxStatusRequest{PodSandboxId: out.sandboxID}); err == nil {
		out.ip = st.GetStatus().GetNetwork().GetIp()
	}
	cancel()
	for _, ctr := range p.Containers {
		id, err := c.startContainer(out.sandboxID, cfg, p, ctr, 0)
		if err != nil {
			if rerr := c.removeSandbox(out.sandboxID, cfg.LogDirectory, 0); rerr != nil {
				err = errors.Join(err, rerr)
			}
			return startResult{err: fmt.Errorf("cri: pod %s: %w", p.Name, err)}
		}
		out.ids = append(out.ids, id)
	}
	return out
}

// startContainer creates and starts a container in a sandbox.
func (c caller) startContainer(sandboxID string, sandbox *runtimeapi.PodSandboxConfig, p Pod, ctr Container, attempt uint32) (string, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	created, err := c.client.runtime.CreateContainer(ctx, &runtimeapi.CreateContainerRequest{
		PodSandboxId:  sandboxID,
		Config:        containerConfig(c.node, p, ctr, attempt),
		SandboxConfig: sandbox,
	})
	if err != nil {
		return "", fmt.Errorf("create container %s: %w", ctr.Name, err)
	}
	id := created.GetContainerId()
	if _, err := c.client.runtime.StartContainer(ctx, &runtimeapi.StartContainerRequest{ContainerId: id}); err != nil {
		rctx, rcancel := c.ctx()
		_, _ = c.client.runtime.RemoveContainer(rctx, &runtimeapi.RemoveContainerRequest{ContainerId: id})
		rcancel()
		return "", fmt.Errorf("start container %s: %w", ctr.Name, err)
	}
	return id, nil
}

// restartResult is what restarting a container made.
type restartResult struct {
	id string
	// sandboxGone is set when the sandbox can't take a container any more:
	// the whole pod must be started again.
	sandboxGone bool
	err         error
}

// restartContainer replaces a container that exited with a new one, in the
// same sandbox.
func (c caller) restartContainer(sandboxID, uid string, sandboxAttempt uint32, p Pod, ctr Container, oldID string, attempt uint32) restartResult {
	if err := c.ensureImage(ctr); err != nil {
		return restartResult{err: err}
	}
	ctx, cancel := c.ctx()
	st, err := c.client.runtime.PodSandboxStatus(ctx, &runtimeapi.PodSandboxStatusRequest{PodSandboxId: sandboxID})
	cancel()
	if notFound(err) || (err == nil && st.GetStatus().GetState() != runtimeapi.PodSandboxState_SANDBOX_READY) {
		return restartResult{sandboxGone: true, err: errors.New("the sandbox is gone")}
	}
	if err != nil {
		return restartResult{err: err}
	}
	if oldID != "" {
		ctx, cancel := c.ctx()
		_, err := c.client.runtime.RemoveContainer(ctx, &runtimeapi.RemoveContainerRequest{ContainerId: oldID})
		cancel()
		if err != nil && notFound(err) == false {
			return restartResult{err: fmt.Errorf("remove container %s: %w", ctr.Name, err)}
		}
	}
	cfg := sandboxConfig(c.options, c.node, p, uid, sandboxAttempt)
	id, err := c.startContainer(sandboxID, cfg, p, ctr, attempt)
	if err != nil {
		return restartResult{err: err}
	}
	return restartResult{id: id}
}

// ensureImage pulls a container's image as its PullPolicy says.
func (c caller) ensureImage(ctr Container) error {
	if ctr.PullPolicy != PullAlways {
		ctx, cancel := c.ctx()
		st, err := c.client.images.ImageStatus(ctx, &runtimeapi.ImageStatusRequest{Image: &runtimeapi.ImageSpec{Image: ctr.Image}})
		cancel()
		if err != nil {
			return fmt.Errorf("cri: image %s: %w", ctr.Image, err)
		}
		if st.GetImage() != nil {
			return nil
		}
		if ctr.PullPolicy == PullNever {
			return fmt.Errorf("%w: image %s is not present, and container %s has PullPolicy Never", ErrNotFound, ctr.Image, ctr.Name)
		}
	}
	_, err := c.pull(ctr.Image)
	return err
}

// pull pulls an image with the credentials for its registry.
func (c caller) pull(image string) (ImageInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), c.options.PullTimeout)
	defer cancel()
	resp, err := c.client.images.PullImage(ctx, &runtimeapi.PullImageRequest{
		Image: &runtimeapi.ImageSpec{Image: image},
		Auth:  authFor(c.options, image),
	})
	if err != nil {
		return ImageInfo{}, fmt.Errorf("cri: pull %s: %w", image, err)
	}
	st, err := c.client.images.ImageStatus(ctx, &runtimeapi.ImageStatusRequest{Image: &runtimeapi.ImageSpec{Image: image}})
	if err != nil || st.GetImage() == nil {
		return ImageInfo{ID: resp.GetImageRef(), Tags: []string{image}}, nil
	}
	return imageInfo(st.GetImage()), nil
}

func imageInfo(i *runtimeapi.Image) ImageInfo {
	return ImageInfo{
		ID:      i.GetId(),
		Tags:    i.GetRepoTags(),
		Digests: i.GetRepoDigests(),
		Size:    int64(i.GetSize()),
		Pinned:  i.GetPinned(),
	}
}

func (c caller) listImages() ([]ImageInfo, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	resp, err := c.client.images.ListImages(ctx, &runtimeapi.ListImagesRequest{})
	if err != nil {
		return nil, fmt.Errorf("cri: list images: %w", err)
	}
	var out []ImageInfo
	for _, i := range resp.GetImages() {
		out = append(out, imageInfo(i))
	}
	return out, nil
}

// exitInfo is a container found exited, or gone.
type exitInfo struct {
	id         string
	code       int
	reason     string
	finishedAt time.Time
}

// exits finds which of the running containers ids have exited.
func (c caller) exits(ids []string) ([]exitInfo, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	resp, err := c.client.runtime.ListContainers(ctx, &runtimeapi.ListContainersRequest{Filter: &runtimeapi.ContainerFilter{
		LabelSelector: map[string]string{LabelNode: string(c.node), LabelManaged: "true"},
	}})
	if err != nil {
		return nil, err
	}
	running := map[string]bool{}
	for _, ctr := range resp.GetContainers() {
		if ctr.GetState() == runtimeapi.ContainerState_CONTAINER_RUNNING || ctr.GetState() == runtimeapi.ContainerState_CONTAINER_CREATED {
			running[ctr.GetId()] = true
		}
	}
	var out []exitInfo
	for _, id := range ids {
		if running[id] {
			continue
		}
		out = append(out, c.exitOf(ctx, id))
	}
	return out, nil
}

// exitOf returns how a container that doesn't run exited.
func (c caller) exitOf(ctx context.Context, id string) exitInfo {
	st, err := c.client.runtime.ContainerStatus(ctx, &runtimeapi.ContainerStatusRequest{ContainerId: id})
	if err != nil {
		return exitInfo{id: id, code: -1, reason: "Gone", finishedAt: time.Now()}
	}
	s := st.GetStatus()
	e := exitInfo{id: id, code: int(s.GetExitCode()), reason: s.GetReason()}
	if s.GetState() != runtimeapi.ContainerState_CONTAINER_EXITED {
		e.code, e.reason = -1, "Gone"
	}
	if e.reason == "" {
		e.reason = "Completed"
		if e.code != 0 {
			e.reason = "Error"
		}
	}
	e.finishedAt = time.Now()
	if f := s.GetFinishedAt(); f > 0 {
		e.finishedAt = time.Unix(0, f)
	}
	return e
}

// stopPod stops the containers ids, giving each grace to exit after
// SIGTERM (0: SIGKILL at once), and the sandbox, and returns how each
// container exited.
func (c caller) stopPod(sandboxID string, ids []string, grace time.Duration) (map[string]exitInfo, error) {
	// The CRI counts in seconds: a part of one is a whole one.
	timeout := int64((grace + time.Second - 1) / time.Second)
	out := map[string]exitInfo{}
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), c.options.CallTimeout+grace)
		_, err := c.client.runtime.StopContainer(ctx, &runtimeapi.StopContainerRequest{ContainerId: id, Timeout: timeout})
		if err != nil && notFound(err) == false {
			cancel()
			return nil, fmt.Errorf("cri: stop container: %w", err)
		}
		out[id] = c.exitOf(ctx, id)
		cancel()
	}
	if sandboxID == "" {
		return out, nil
	}
	ctx, cancel := c.ctx()
	defer cancel()
	if _, err := c.client.runtime.StopPodSandbox(ctx, &runtimeapi.StopPodSandboxRequest{PodSandboxId: sandboxID}); err != nil && notFound(err) == false {
		return nil, fmt.Errorf("cri: stop the sandbox: %w", err)
	}
	return out, nil
}

// removeSandbox stops and removes a sandbox with its containers, giving
// them stopTimeout to exit, and removes its log directory.
func (c caller) removeSandbox(sandboxID, logs string, stopTimeout time.Duration) error {
	if sandboxID != "" {
		if stopTimeout > 0 {
			// The containers get SIGTERM first: StopPodSandbox kills them.
			ctx, cancel := c.ctx()
			resp, err := c.client.runtime.ListContainers(ctx, &runtimeapi.ListContainersRequest{Filter: &runtimeapi.ContainerFilter{PodSandboxId: sandboxID}})
			cancel()
			if err == nil {
				for _, ctr := range resp.GetContainers() {
					if ctr.GetState() != runtimeapi.ContainerState_CONTAINER_RUNNING {
						continue
					}
					ctx, cancel := context.WithTimeout(context.Background(), c.options.CallTimeout+stopTimeout)
					_, _ = c.client.runtime.StopContainer(ctx, &runtimeapi.StopContainerRequest{ContainerId: ctr.GetId(), Timeout: int64(stopTimeout.Seconds())})
					cancel()
				}
			}
		}
		ctx, cancel := c.ctx()
		defer cancel()
		if _, err := c.client.runtime.StopPodSandbox(ctx, &runtimeapi.StopPodSandboxRequest{PodSandboxId: sandboxID}); err != nil && notFound(err) == false {
			return fmt.Errorf("cri: stop the sandbox: %w", err)
		}
		if _, err := c.client.runtime.RemovePodSandbox(ctx, &runtimeapi.RemovePodSandboxRequest{PodSandboxId: sandboxID}); err != nil && notFound(err) == false {
			return fmt.Errorf("cri: remove the sandbox: %w", err)
		}
	}
	if logs != "" && filepath.IsAbs(logs) {
		_ = os.RemoveAll(logs)
	}
	return nil
}

// seenSandbox is a sandbox of this node found in the runtime.
type seenSandbox struct {
	id      string
	pod     string
	uid     string
	attempt uint32
	ready   bool
	spec    string
	// containers by name: the latest attempt of each.
	containers map[string]seenContainer
}

type seenContainer struct {
	id      string
	attempt uint32
	running bool
}

// sandboxes lists this node's sandboxes and their containers.
func (c caller) sandboxes() ([]seenSandbox, error) {
	labels := map[string]string{LabelNode: string(c.node), LabelManaged: "true"}
	ctx, cancel := c.ctx()
	defer cancel()
	sr, err := c.client.runtime.ListPodSandbox(ctx, &runtimeapi.ListPodSandboxRequest{Filter: &runtimeapi.PodSandboxFilter{LabelSelector: labels}})
	if err != nil {
		return nil, fmt.Errorf("cri: list sandboxes: %w", err)
	}
	cr, err := c.client.runtime.ListContainers(ctx, &runtimeapi.ListContainersRequest{Filter: &runtimeapi.ContainerFilter{LabelSelector: labels}})
	if err != nil {
		return nil, fmt.Errorf("cri: list containers: %w", err)
	}
	var out []seenSandbox
	index := map[string]int{}
	for _, s := range sr.GetItems() {
		index[s.GetId()] = len(out)
		out = append(out, seenSandbox{
			id:         s.GetId(),
			pod:        s.GetLabels()[LabelPod],
			uid:        s.GetMetadata().GetUid(),
			attempt:    s.GetMetadata().GetAttempt(),
			ready:      s.GetState() == runtimeapi.PodSandboxState_SANDBOX_READY,
			spec:       s.GetLabels()[LabelSpec],
			containers: map[string]seenContainer{},
		})
	}
	for _, ctr := range cr.GetContainers() {
		i, ok := index[ctr.GetPodSandboxId()]
		if ok == false {
			continue
		}
		name := ctr.GetLabels()[LabelContainer]
		seen := seenContainer{id: ctr.GetId(), attempt: ctr.GetMetadata().GetAttempt(), running: ctr.GetState() == runtimeapi.ContainerState_CONTAINER_RUNNING}
		if have, ok := out[i].containers[name]; ok && have.attempt > seen.attempt {
			continue
		}
		out[i].containers[name] = seen
	}
	return out, nil
}

func (c caller) execSync(id string, argv []string, timeout time.Duration) (Result, error) {
	ctx, cancel := c.ctx()
	if timeout > 0 {
		cancel()
		ctx, cancel = context.WithTimeout(context.Background(), timeout+c.options.CallTimeout)
	}
	defer cancel()
	resp, err := c.client.runtime.ExecSync(ctx, &runtimeapi.ExecSyncRequest{ContainerId: id, Cmd: argv, Timeout: int64((timeout + time.Second - 1) / time.Second)})
	if err != nil {
		return Result{}, fmt.Errorf("cri: exec: %w", err)
	}
	return Result{Stdout: resp.GetStdout(), Stderr: resp.GetStderr(), ExitCode: int(resp.GetExitCode())}, nil
}
