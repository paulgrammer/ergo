module github.com/paulgrammer/ergo/raft/examples

go 1.26.0

require (
	ergo.services/ergo v1.999.330
	github.com/paulgrammer/ergo/raft v0.0.0
)

require (
	ergo.services/actor/health v0.1.0 // indirect
	ergo.services/actor/metrics v0.3.0 // indirect
	ergo.services/application/radar v0.1.0 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/klauspost/compress v1.17.9 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/prometheus/client_golang v1.20.5 // indirect
	github.com/prometheus/client_model v0.6.1 // indirect
	github.com/prometheus/common v0.55.0 // indirect
	github.com/prometheus/procfs v0.15.1 // indirect
	go.etcd.io/bbolt v1.5.1 // indirect
	go.etcd.io/raft/v3 v3.7.0 // indirect
	golang.org/x/sys v0.45.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace github.com/paulgrammer/ergo/raft => ../
