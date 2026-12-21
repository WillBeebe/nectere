module github.com/WillBeebe/nectere

go 1.26.0

require (
	github.com/WillBeebe/comlink v1.5.0
	github.com/WillBeebe/concordia v0.0.0-20261213220600-37f632836c2d
	github.com/WillBeebe/eventum v0.0.0-00010101000000-000000000000
	github.com/WillBeebe/fabrica v0.1.1-0.20261218054245-8ce383d3c4ea
	github.com/WillBeebe/forum v0.0.0-20261213220523-8840e4b6371b
	github.com/WillBeebe/instantia v0.1.0
	github.com/WillBeebe/memoria v0.0.0-20261219150614-41869147be37
	github.com/WillBeebe/nectere-extensions v1.0.1
	github.com/WillBeebe/nexum/v3 v3.6.0
	github.com/WillBeebe/pactum v0.0.0-20261213220523-05fb0e462670
	github.com/WillBeebe/portus v0.0.0-20261214044438-2d7834092dca
	github.com/WillBeebe/speculum v0.0.0-20261220232531-2d3527fc122b
	github.com/WillBeebe/testis v0.0.0-20261216065754-a7be5b86d00f
	github.com/WillBeebe/vestigium v0.0.0-20261220231820-2d2d6882da47
	golang.org/x/sys v0.49.0
	gopkg.in/yaml.v3 v3.0.1
	modernc.org/sqlite v1.64.0
)

require (
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/jsonschema-go v0.4.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/modelcontextprotocol/go-sdk v1.4.1 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.4 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	golang.org/x/oauth2 v0.34.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

// Temporary local workspace replace directives for pre-release Catena P2A/P2B integration; remove on tag/release.
replace (
	github.com/WillBeebe/eventum => ../eventum
	github.com/WillBeebe/nexum/v3 => ../nexum
)
