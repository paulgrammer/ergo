package exec

import "time"

const (
	// Name is the application's name.
	Name = "exec"

	// DefaultWindow is how many bytes of output a session sends before the
	// caller acknowledges them (Options.Window).
	DefaultWindow = 1 << 20
	// DefaultMaxSessions limits the sessions and runs at once.
	DefaultMaxSessions = 64
	// DefaultMaxOutput limits what Run collects from each stream.
	DefaultMaxOutput = 1 << 20
	// DefaultRunTimeout is a Run's time limit when neither the command nor
	// the Cmd gives one.
	DefaultRunTimeout = time.Minute
	// DefaultKillGrace is how long a command has between SIGTERM and SIGKILL.
	DefaultKillGrace = 5 * time.Second
	// DefaultCallTimeout limits a request to the manager, in seconds. Run
	// adds its own time limit to it.
	DefaultCallTimeout = 30
	// DefaultImageWait is how much longer RunOn and StartOn wait for a
	// Cmd with an Image: the node may pull it first.
	DefaultImageWait = 10 * time.Minute

	// chunkSize is the most one Output carries.
	chunkSize = 32 << 10
	// drainAfterExit is how long output may keep coming after the command
	// exits, from processes it left behind, before the streams are closed.
	drainAfterExit = 2 * time.Second

	nameSup     = "exec_sup"
	nameManager = "exec_manager"
)
