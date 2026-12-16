package mcp

// Shared tool-schema descriptions for node-label scheduling (see docs/NODE_SCHEDULING.md).
const (
	nodeSelectorDesc          = "Optional hard node selector over merged host labels (Kubernetes label-selector syntax, comma = AND): k=v, k!=v, k in (a,b), k notin (a,b), k, !k, k>N, k<N. System labels use the nectere.io/ prefix (e.g. 'nectere.io/git-ref=true,nectere.io/size in (medium,large)'); hosts that do not match are rejected"
	preferredNodeSelectorDesc = "Optional soft node selector (same syntax as node_selector); matching hosts get a score bonus but non-matching hosts stay eligible"
	tolerationsDesc           = "Optional comma-separated taint tolerations: key=value:Effect, key:Effect, key (any value/effect), or '*' (tolerate all). Effects: NoSchedule (hard) or PreferNoSchedule (soft penalty)"
)
