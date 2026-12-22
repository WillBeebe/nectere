package main

import (
	"html/template"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/memoria/scene"
)

type transferViewDisplay struct {
	transferView
	Writers []enrollment
}
type transferRecallDisplay struct {
	Mode, Answer, Status string
	Sources              []int
	ElapsedMS            int64
}
type transferProbeDisplay struct {
	transferProbe
	Readers []transferRecallDisplay
}
type transferHistoryDisplay struct {
	ID     int
	Views  []transferViewDisplay
	Probes []transferProbeDisplay
}
type transferFollowupDisplay struct {
	Title, Description, URL string
	Results                 transferResults
}

func estimateText(v scene.Estimate) string {
	parts := []string{v.Object, v.Color, v.Position, v.Action}
	for i, p := range parts {
		if p == "" {
			parts[i] = "unknown"
		}
	}
	return strings.Join(parts, " · ")
}

func TestRenderTransferReport(t *testing.T) {
	root := os.Getenv("NECTERE_TRANSFER_REPLAY")
	if root == "" {
		t.Skip("set NECTERE_TRANSFER_REPLAY to build the report")
	}
	var histories []transferHistory
	var writes []enrollment
	var reads []recallReceipt
	var graded transferResults
	for _, file := range []struct {
		name string
		dst  any
	}{{"fixture.json", &histories}, {"enrollment.json", &writes}, {"recall.json", &reads}, {"results.json", &graded}} {
		if err := readStudy(root, file.name, file.dst); err != nil {
			t.Fatal(err)
		}
	}
	var panels []transferHistoryDisplay
	for _, h := range histories {
		panel := transferHistoryDisplay{ID: h.ID}
		for _, v := range h.Views {
			display := transferViewDisplay{transferView: v}
			for _, r := range writes {
				if r.History == h.ID && r.Turn == v.Turn {
					display.Writers = append(display.Writers, r)
				}
			}
			panel.Views = append(panel.Views, display)
		}
		for i, p := range h.Probes {
			display := transferProbeDisplay{transferProbe: p}
			for _, mode := range memoryModes {
				for _, r := range reads {
					if r.History != h.ID || r.Probe != i+1 || r.Memory != mode {
						continue
					}
					cell := transferRecallDisplay{Mode: mode, Answer: r.Response.Answer, Sources: r.Response.Sources, ElapsedMS: r.ElapsedMS, Status: "incorrect"}
					if correct(p, r) {
						cell.Status = "correct"
					}
					if r.Problem != "" {
						cell.Answer = r.Problem
						cell.Status = "failed"
					}
					display.Readers = append(display.Readers, cell)
				}
			}
			panel.Probes = append(panel.Probes, display)
		}
		panels = append(panels, panel)
	}
	page, err := template.New("report").Funcs(template.FuncMap{"estimate": estimateText, "upper": strings.ToUpper}).Parse(transferReportHTML)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.Create(filepath.Join(root, "report.html"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	title := "Does a smarter observer make a better memory?"
	description := "Qwen and Luna saw identical three-frame scenes. Each recorded six coded observations per history. Fresh Qwen readers saw a question and only one frozen Memoria, or a perfect or empty memory as a control."
	switch filepath.Base(root) {
	case "horizontal":
		title = "Clarifying horizontal position"
		description = "Both models saw the same ten moving-object scenes again with an explicit horizontal-position instruction. Still observations were held fixed. Qwen read the revised memories in fresh requests. Perfect and empty memory receipts are reused."
	case "review":
		title = "Can a Memoria Cogito repair another Cogito's observations?"
		description = "Both reviewers received the original Qwen description and proposed estimate, without images or held-out questions. The illustrations below show the original source for human inspection. Qwen and Luna labels here identify the text-only reviewer; all resulting memories originated from Qwen's vision."
	}
	var joins []joinReaderScore
	if err := readStudy(root, "luna-join-results.json", &joins); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var followups []transferFollowupDisplay
	for _, f := range []transferFollowupDisplay{
		{Title: "Clarified position", Description: "Ten moving observations repeated with explicit horizontal position. The twenty still observations are reused.", URL: "horizontal/report.html"},
		{Title: "Independent memory review", Description: "Both reviewers see only Qwen's original description and proposed code. Every visual observation originates from Qwen.", URL: "review/report.html"},
	} {
		path := filepath.Join(root, filepath.Dir(f.URL))
		if err := readStudy(path, "results.json", &f.Results); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatal(err)
		}
		followups = append(followups, f)
	}
	if err := page.Execute(out, struct {
		Title, Description string
		Results            transferResults
		Histories          []transferHistoryDisplay
		Joins              []joinReaderScore
		Followups          []transferFollowupDisplay
	}{title, description, graded, panels, joins, followups}); err != nil {
		t.Fatal(err)
	}
}

const transferReportHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Memoria · Visual Memory Transfer</title>
<style>
:root{font:16px/1.5 system-ui,sans-serif;color:#182d36;background:#f8f8f4;font-variant-numeric:tabular-nums;--line:#cfd8d9;--good:#d9eee2;--bad:#f3e2dd}
*{box-sizing:border-box}body{margin:0}main{max-width:1220px;margin:auto;padding:34px clamp(15px,4vw,48px) 54px}header{margin-bottom:28px}
h1{font:500 clamp(33px,5vw,54px)/1.08 Georgia,serif;letter-spacing:-1.5px;margin:12px 0}h2{font-size:23px;margin:26px 0 10px}h3{margin:0 0 6px}
p{max-width:88ch}small,.muted{color:#53666a}small{display:block}a{color:#245f75}table{border-collapse:collapse;width:100%;background:white;border:1px solid var(--line);font-size:14px}td,th{padding:9px 12px;text-align:left;border-bottom:1px solid var(--line);vertical-align:top}th{background:#e9eeeb;font-size:13px}td strong{font-size:17px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:15px}.card,details{background:white;border:1px solid var(--line);border-radius:12px;padding:15px;margin:12px 0}summary{cursor:pointer;font-size:19px;font-weight:650}
.tablewrap{overflow:auto}.frames{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:7px}.frames img{display:block;width:100%;height:auto;border-radius:7px}
.estimate{font-size:14px;font-weight:600}.writer{border-left:3px solid #869b9b;padding-left:9px;margin:6px 0}.writer.luna{border-color:#6479b1}.writer.qwen{border-color:#34886e}
.correct{background:var(--good)}.incorrect{background:var(--bad)}.failed{background:#eee;color:#6b342b}.verdict{font-weight:650}.truth{font-size:14px;color:#275447}
@media(max-width:760px){.two{grid-template-columns:1fr}td,th{padding:7px 9px}.probe{min-width:170px}.card{padding:12px}}
</style></head><body><main>
<header><small>Cogitamus / Visual memory lab · 30 observations · 50 read-only questions</small><h1>{{.Title}}</h1><p>{{.Description}}</p></header>
<h2>What each model stored</h2><div class="tablewrap"><table><thead><tr><th>Observer</th><th>Object</th><th>Color</th><th>Position</th><th>Action</th><th>All four</th><th>Failures</th></tr></thead><tbody>{{range .Results.Writers}}<tr><td><strong>{{upper .Model}}</strong></td><td>{{.Object}}/{{.Views}}</td><td>{{.Color}}/{{.Views}}</td><td>{{.Position}}/{{.Views}}</td><td>{{.Action}}/{{.Views}}</td><td>{{.All}}/{{.Views}}</td><td>{{.Failures}}</td></tr>{{end}}</tbody></table></div>
<h2>Same fresh Qwen, different memories</h2><div class="tablewrap"><table><thead><tr><th>Memory</th><th>Exact answer / 50</th><th>Exact + cited / 50</th><th>Direct / 20</th><th>Object lookup / 10</th><th>Two observations / 15</th><th>Unknown / 5</th><th>Failures</th></tr></thead><tbody>{{range .Results.Readers}}<tr><td><strong>{{upper .Memory}}</strong></td><td>{{.Correct}}</td><td>{{.Cited}}</td><td>{{.Direct}}</td><td>{{.Lookup}}</td><td>{{.Join}}</td><td>{{.Absent}}</td><td>{{.Failures}}</td></tr>{{end}}</tbody></table></div>
<p>On the same questions, only Luna's memory produced a correct answer {{.Results.Paired.LunaOnly}} times, only Qwen's {{.Results.Paired.QwenOnly}} times, both {{.Results.Paired.Both}} times and neither {{.Results.Paired.Neither}} times.</p>
{{if .Joins}}<h2>Reasoning across two observations</h2><div class="tablewrap"><table><thead><tr><th>Reader</th><th>Memory</th><th>Exact answers / 15</th><th>Exact + both citations / 15</th><th>Failures</th></tr></thead><tbody>{{range .Joins}}<tr><td>{{upper .Reader}}</td><td>{{upper .Memory}}</td><td><strong>{{.Correct}}</strong></td><td>{{.Cited}}</td><td>{{.Failures}}</td></tr>{{end}}</tbody></table></div><p><a href="luna-join-recall.json">All Luna join-reader receipts</a></p>{{end}}
{{range .Followups}}<section class="card"><h3><a href="{{.URL}}">{{.Title}}</a></h3><p>{{.Description}}</p><div class="tablewrap"><table><thead><tr><th>Observer or reviewer</th><th>All four fields / 30</th></tr></thead><tbody>{{range .Results.Writers}}<tr><td>{{upper .Model}}</td><td>{{.All}}</td></tr>{{end}}</tbody></table></div><div class="tablewrap"><table><thead><tr><th>Memory used by Qwen</th><th>Exact / 50</th><th>Two observations / 15</th></tr></thead><tbody>{{range .Results.Readers}}<tr><td>{{upper .Memory}}</td><td>{{.Correct}}</td><td>{{.Join}}</td></tr>{{end}}</tbody></table></div></section>{{end}}
<h2>Inspect each history</h2><p class="muted">Select a history to inspect its three camera frames, stored codes and read-only answers. A green answer cell matches the fixture. Citation credit additionally requires the specified source observations.</p>
{{range .Histories}}<details><summary>History {{.ID}}</summary>
{{range .Views}}<section class="card"><h3>Observation {{.Turn}}</h3><p>{{.Prompt}}</p><div class="frames">{{range .Frames}}<a href="{{.}}" target="_blank"><img src="{{.}}" loading="lazy" alt="Synthetic camera frame"></a>{{end}}</div><p class="truth">Fixture {{estimate .Truth}}</p><div class="two">{{range .Writers}}<div class="writer {{.Model}}"><small>{{upper .Model}} · {{.ElapsedMS}} ms</small><p class="estimate">{{estimate .Estimate}}</p><p>{{if .Problem}}{{.Problem}}{{else}}{{.Response}}{{end}}</p></div>{{end}}</div></section>{{end}}
<h3>Fresh Qwen answers</h3><div class="tablewrap"><table><thead><tr><th>Question</th><th>Expected</th><th>Qwen memory</th><th>Luna memory</th><th>Perfect memory</th><th>Empty</th></tr></thead><tbody>{{range .Probes}}<tr><td class="probe">{{.Question}}<small>{{.Kind}}</small></td><td>{{.Expected}}<small>Required {{.Sources}}</small></td>{{range .Readers}}<td class="{{.Status}}"><span class="verdict">{{.Answer}}</span><small>Sources {{.Sources}}</small><small>{{.ElapsedMS}} ms</small></td>{{end}}</tr>{{end}}</tbody></table></div></details>{{end}}
<footer><small>Generated synthetic scenes and exact fixture labels. The perfect-memory arm measures reading a correct coded graph of observations; the experiment uses a six-observation history and does not change weights. All reader prompts are stateless and use the same local model.</small></footer>
</main></body></html>`
