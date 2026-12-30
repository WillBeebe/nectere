// Optional enhanced voice command module (github.com/WillBeebe/nectere/voice,
// NOT nectere/v2/voice). Staging runs resolve the unpublished parent module
// github.com/WillBeebe/nectere/v2 via a disposable external go.work; final
// parent require pinning and standalone go.sum verification run in P02 after a
// clean root nectere/v2 tag is published.
module github.com/WillBeebe/nectere/voice

go 1.27.0

require github.com/WillBeebe/ada-conversation v0.2.1
