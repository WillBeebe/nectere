package relay

import (
	"bytes"
	"html/template"
	"net/http"
	"strings"
)

const strictHTMLCSP = "default-src 'none'; script-src 'none'; style-src 'unsafe-inline'; img-src 'none'; connect-src 'none'; frame-ancestors 'none'; base-uri 'none'"

type providerPickerItem struct {
	ID          string
	DisplayName string
	Type        string
}

type pickerPageData struct {
	ClientName string
	ClientID   string
	Resource   string
	Scopes     []string
	TxID       string
	Providers  []providerPickerItem
}

type consentPageData struct {
	ClientName      string
	ClientID        string
	RedirectURI     string
	Resource        string
	UserID          string
	ProviderDisplay string
	IdentityDisplay string
	PeersDisplay    string
	CanRead         bool
	CanCoord        bool
	TxID            string
	CSRFToken       string
}

type errorPageData struct {
	StatusCode int
	Title      string
	Message    string
}

var (
	pickerTmpl = template.Must(template.New("picker").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sign in to Nectere Relay</title>
<style>
body{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:24px;display:flex;justify-content:center;align-items:center;min-height:100vh}
.card{background:#1e293b;border:1px solid #334155;border-radius:12px;max-width:460px;width:100%;padding:28px;box-sizing:border-box}
h1{margin:0 0 8px;font-size:1.35rem;color:#f8fafc}
p{margin:0 0 16px;color:#94a3b8;line-height:1.5;font-size:.95rem}
.meta{background:#0f172a;border:1px solid #334155;border-radius:8px;padding:12px;margin-bottom:20px;font-size:.85rem}
.meta div{margin:4px 0;word-break:break-all}
.label{color:#64748b}
.btn{display:block;width:100%;box-sizing:border-box;text-align:center;padding:12px 16px;margin:10px 0;border-radius:8px;background:#2563eb;color:#fff;text-decoration:none;font-weight:600;border:none}
.btn:hover{background:#1d4ed8}
code{background:#0f172a;padding:2px 5px;border-radius:4px;font-size:.85em;color:#cbd5e1}
</style>
</head>
<body>
<main class="card">
<h1>Sign in to Nectere Relay</h1>
<p>Select an identity provider to authenticate <strong>{{.ClientName}}</strong>.</p>
<div class="meta">
<div><span class="label">Client ID:</span> <code>{{.ClientID}}</code></div>
<div><span class="label">Resource:</span> <code>{{.Resource}}</code></div>
{{if .Scopes}}<div><span class="label">Requested scopes:</span>{{range .Scopes}} <code>{{.}}</code>{{end}}</div>{{end}}
</div>
<nav aria-label="Identity Providers">
{{range .Providers}}
<a class="btn" href="/oauth/login/{{.ID}}?tx={{$.TxID}}">Continue with {{.DisplayName}}</a>
{{end}}
</nav>
</main>
</body>
</html>
`))

	consentTmpl = template.Must(template.New("consent").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Authorize Nectere Relay Access</title>
<style>
body{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:24px;display:flex;justify-content:center;align-items:center;min-height:100vh}
.card{background:#1e293b;border:1px solid #334155;border-radius:12px;max-width:520px;width:100%;padding:28px;box-sizing:border-box}
h1{margin:0 0 8px;font-size:1.35rem;color:#f8fafc}
p{margin:0 0 16px;color:#94a3b8;line-height:1.5;font-size:.95rem}
.meta{background:#0f172a;border:1px solid #334155;border-radius:8px;padding:12px;margin-bottom:18px;font-size:.85rem}
.meta div{margin:4px 0;word-break:break-all}
.label{color:#64748b}
fieldset{border:1px solid #334155;border-radius:8px;padding:12px 14px;margin:0 0 18px}
legend{color:#cbd5e1;font-weight:600;padding:0 6px;font-size:.9rem}
.scope-opt{display:flex;align-items:flex-start;gap:10px;margin:10px 0;font-size:.9rem;cursor:pointer}
.actions{display:flex;gap:12px}
.btn{flex:1;padding:11px 16px;border-radius:8px;font-weight:600;border:none;cursor:pointer;font-size:.95rem}
.primary{background:#2563eb;color:#fff}
.primary:hover{background:#1d4ed8}
.secondary{background:#334155;color:#e2e8f0}
.secondary:hover{background:#475569}
code{background:#0f172a;padding:2px 5px;border-radius:4px;font-size:.85em;color:#cbd5e1}
</style>
</head>
<body>
<main class="card">
<h1>Authorize Access</h1>
<p><strong>{{.ClientName}}</strong> is requesting access to your Nectere relay.</p>
<div class="meta">
<div><span class="label">Signed in as:</span> <code>{{.IdentityDisplay}}</code> via {{.ProviderDisplay}}</div>
<div><span class="label">Policy user:</span> <code>{{.UserID}}</code></div>
<div><span class="label">Client ID:</span> <code>{{.ClientID}}</code></div>
<div><span class="label">Redirect URI:</span> <code>{{.RedirectURI}}</code></div>
<div><span class="label">Resource:</span> <code>{{.Resource}}</code></div>
<div><span class="label">Authorized peers:</span> <code>{{.PeersDisplay}}</code></div>
</div>
<form method="POST" action="/oauth/consent">
<input type="hidden" name="tx" value="{{.TxID}}">
<input type="hidden" name="csrf_token" value="{{.CSRFToken}}">
<fieldset>
<legend>Granted Scopes (you may downgrade access)</legend>
{{if .CanRead}}
<label class="scope-opt">
<input type="checkbox" name="scope" value="mcp:read" checked>
<span><code>mcp:read</code> — Read-only swarm status, board messages, artifacts, blackboards, proofs, federation peers, workspace status, and model catalog.</span>
</label>
{{end}}
{{if .CanCoord}}
<label class="scope-opt">
<input type="checkbox" name="scope" value="mcp:coord" checked>
<span><code>mcp:coord</code> — Mutate swarms, spawn/manage workers, create/resolve tasks, post board/workspace messages, vote/resolve Accords, and run verified checks. (Uncheck to downgrade to read-only.)</span>
</label>
{{end}}
</fieldset>
<div class="actions">
<button type="submit" name="decision" value="deny" class="btn secondary">Deny</button>
<button type="submit" name="decision" value="approve" class="btn primary">Approve</button>
</div>
</form>
</main>
</body>
</html>
`))

	errorTmpl = template.Must(template.New("error").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Title}}</title>
<style>
body{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:24px;display:flex;justify-content:center;align-items:center;min-height:100vh}
.card{background:#1e293b;border:1px solid #7f1d1d;border-radius:12px;max-width:460px;width:100%;padding:28px;box-sizing:border-box}
h1{margin:0 0 8px;font-size:1.3rem;color:#fca5a5}
p{margin:0;color:#cbd5e1;line-height:1.5;font-size:.95rem}
</style>
</head>
<body>
<main class="card">
<h1>{{.StatusCode}} — {{.Title}}</h1>
<p>{{.Message}}</p>
</main>
</body>
</html>
`))
)

func writeStrictHTMLHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Content-Security-Policy", strictHTMLCSP)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

func renderHTMLTemplate(w http.ResponseWriter, status int, tmpl *template.Template, data any) {
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		writeStrictHTMLHeaders(w)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("internal template error"))
		return
	}
	writeStrictHTMLHeaders(w)
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

func renderHTMLError(w http.ResponseWriter, status int, title, msg string) {
	if strings.TrimSpace(title) == "" {
		title = http.StatusText(status)
	}
	renderHTMLTemplate(w, status, errorTmpl, errorPageData{
		StatusCode: status,
		Title:      title,
		Message:    msg,
	})
}
