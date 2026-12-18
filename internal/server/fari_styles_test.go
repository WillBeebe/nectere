package server

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
)

type fariSegmentLayout struct {
	Widths       []float64 `json:"widths"`
	Scroll       float64   `json:"scroll"`
	Client       float64   `json:"client"`
	Border       string    `json:"border"`
	FirstClicked bool      `json:"firstClicked"`
	LastClicked  bool      `json:"lastClicked"`
}

func TestFariKeyedProgressStylesLayout(t *testing.T) {
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME to run computed CSS layout checks")
	}
	css, err := os.ReadFile("assets/styles.css")
	if err != nil {
		t.Fatal(err)
	}
	html := `<!doctype html><html><head><meta charset="utf-8"><style>` + string(css) + `</style></head><body>
<div id="sw-step-bar" class="fari-steps" style="width:300px"><div id="one" class="board-step-bar style-pulse"></div><div id="many" class="board-step-bar style-pulse" style="width:200px"></div></div>
<script>
for (const [id,n] of [['one',1],['many',64]]) { const bar=document.getElementById(id); for(let i=0;i<n;i++){const s=document.createElement('button');s.className='board-step-seg '+(i===0?'is-work':'is-ok');bar.append(s)} }
const many=document.getElementById('many'), buttons=[...many.querySelectorAll('button')], clicked=new Set(); many.addEventListener('click',e=>clicked.add(e.target)); buttons[0].click(); many.scrollLeft=many.scrollWidth; buttons[63].click();
const result={}; for(const id of ['one','many']) { const b=document.getElementById(id), ss=[...b.querySelectorAll('button')], cs=getComputedStyle(ss[0]); result[id]={widths:ss.map(s=>s.getBoundingClientRect().width),scroll:b.scrollWidth,client:b.clientWidth,border:cs.borderLeftWidth,firstClicked:clicked.has(buttons[0]),lastClicked:clicked.has(buttons[63])}; }
document.title='LAYOUT_RESULT:'+JSON.stringify(result);
</script></body></html>`
	path := filepath.Join(t.TempDir(), "layout.html")
	if err = os.WriteFile(path, []byte(html), 0600); err != nil {
		t.Fatal(err)
	}
	profile := filepath.Join(t.TempDir(), "chrome-profile")
	out, err := exec.Command(browser, "--headless", "--disable-gpu", "--user-data-dir="+profile, "--dump-dom", "file://"+path).CombinedOutput()
	if err != nil {
		t.Fatalf("Chrome layout run: %v\n%s", err, out)
	}
	match := regexp.MustCompile(`<title>LAYOUT_RESULT:(.*?)</title>`).FindSubmatch(out)
	if len(match) != 2 {
		t.Fatal("Chrome did not return computed layout measurements")
	}
	var layouts map[string]fariSegmentLayout
	if err = json.Unmarshal(match[1], &layouts); err != nil {
		t.Fatalf("parse Chrome measurements: %v", err)
	}
	one, many := layouts["one"], layouts["many"]
	if len(one.Widths) != 1 || one.Widths[0] < 290 || one.Border != "1px" {
		t.Errorf("one pulse segment should fill its group and retain border: %+v", one)
	}
	if len(many.Widths) != 64 || many.Scroll <= many.Client || many.Border != "1px" || !many.FirstClicked || !many.LastClicked {
		t.Errorf("64 pulse buttons should overflow, retain borders, and receive first/last clicks after scrolling: %+v", many)
	}
	for i, w := range many.Widths {
		if w < 24 {
			t.Errorf("button %d hit target %.2fpx is below 24px", i, w)
			break
		}
	}
}
