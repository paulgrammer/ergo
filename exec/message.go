package exec

import "ergo.services/ergo/gen"

// Requests to the manager, and its reply.
type requestRun struct{ Cmd Cmd }
type requestStart struct{ Cmd Cmd }
type requestList struct{}

type reply struct {
	Result   Result
	Session  gen.PID
	Sessions []SessionInfo
	Error    string
	Denied   bool
	Unknown  bool
}

// Messages to a session, from its caller.
type messageAck struct{ Bytes int }
type messageInput struct{ Data []byte }
type messageCloseInput struct{}
type messageResize struct{ Rows, Cols uint16 }
type messageSignal struct{ Name string }

func networkTypes() []any {
	return []any{
		Cmd{}, Result{}, Output{}, Exited{}, SessionInfo{},
		requestRun{}, requestStart{}, requestList{}, reply{},
		messageAck{}, messageInput{}, messageCloseInput{}, messageResize{}, messageSignal{},
	}
}

// Internal messages, from goroutines on this node.
type messageRunDone struct {
	metric string
	to     gen.PID
	ref    gen.Ref
	result Result
	err    error
}

type messageBegin struct{}
type messageChunk struct {
	stderr bool
	data   []byte
}
type messageDone struct {
	code   int
	signal string
	err    error
}
type messageTimeout struct{}
type messageKill struct{}
