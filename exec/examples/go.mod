module github.com/paulgrammer/ergo/exec/examples

go 1.26.0

require (
	ergo.services/ergo v1.999.330
	github.com/paulgrammer/ergo/exec v0.0.0
	golang.org/x/term v0.40.0
)

require (
	github.com/creack/pty v1.1.24 // indirect
	golang.org/x/sys v0.41.0 // indirect
)

replace github.com/paulgrammer/ergo/exec => ../
