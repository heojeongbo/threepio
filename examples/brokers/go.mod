module github.com/heojeongbo/threepio/examples/brokers

go 1.26.0

require (
	github.com/eclipse/paho.golang v0.24.0
	github.com/heojeongbo/threepio v0.3.0
	github.com/nats-io/nats.go v1.56.0
	github.com/stretchr/testify v1.11.1
)

require (
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/net v0.58.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

// The drivers are checked against the package as it is here.
replace github.com/heojeongbo/threepio => ../..
