package corpus

import (
	"math/rand"
	"strings"
)

// This vocabulary is intentionally separate from the broader speech corpus.
// The reconsideration task asks whether one *arbitrary* instance is suitable.
var reconsiderKinds = strings.Fields("charger notebook key wallet flashlight ticket bottle towel scarf folder pencil tablet map mug sweater book umbrella envelope apron eraser helmet cable phone stapler mirror blanket backpack cup marker watch knife spoon brush")

// Both classes use the same request forms. A near miss such as "find my
// charger" is a valid question elsewhere, but cannot authorize this search.
var requestForms = strings.Split(strings.TrimSpace(`
where might i find X
can someone tell me where to find X
could you show me where X is
where would i look for X
where should i go to get X
where is X around here
do you know where i could get X
any idea where i can find X
is there somewhere i could pick up X
help me track down X
could you please locate X
can you find X for me
would you look for X
please point me to X
tell me where to look for X
look up the location of X
show me where to get X
let me know where i could find X
i am looking for X can you help
i need to find X
can you help me get hold of X
could you see if you can find X
i could use X where should i look
whereabouts could i get X
can you check where to find X
please see if there is X nearby
where can we borrow X
do you have a location for X
`), "\n")

var declinedForms = strings.Split(strings.TrimSpace(`
i am not looking for X
do not look for X
please don't find X
there is no need to locate X
stop searching for X
forget about finding X
i found X in the kitchen
i borrowed X from my friend
X is on the table
put X in the drawer
remember i left X on the shelf
forget where i put X
who has X
who gave me X
how much does X cost
do you know how to use X
i will look for X tomorrow
i plan to get X next week
remind me to find X later
tomorrow i will give X to my sister
my friend asked where to find X
did i ask you to find X
i was wondering about X
if i needed X
i cannot decide between X and Y
where did i leave my
where can i get one
could you look for it
`), "\n")

func indefinite(kind string) string {
	if strings.Contains("aeiou", kind[:1]) {
		return "an " + kind
	}
	return "a " + kind
}

func reconsiderTurn(r *rand.Rand, positive bool) Example {
	first := pick(r, reconsiderKinds)
	second := pick(r, reconsiderKinds)
	for second == first {
		second = pick(r, reconsiderKinds)
	}
	a, b := indefinite(first), indefinite(second)
	form := pick(r, requestForms)
	target := a
	e := Example{Op: "unknown"}
	if positive {
		e.Op, e.Subject = "where", first
		switch r.Intn(10) {
		case 0, 1:
			target = "any " + first
		case 2, 3:
			target = b + " " + pick(r, richWords['q']) + " " + a
		case 4:
			// A discarded noun can come *after* the correct one too.
			form += " not " + b
		case 5:
			form = "i said " + b + " but i changed my mind " + form
		case 6:
			form += pick(r, []string{" any one will do", " whichever is handy", " it does not matter which one"})
		}
	} else {
		switch r.Intn(10) {
		case 0, 1:
			target = pick(r, []string{"my", "our", "her", "his", "their", "that", "the blue", "my old"}) + " " + first
		case 2:
			target = a + pick(r, []string{" or ", " and ", " together with "}) + b
		case 3:
			form += pick(r, []string{" never mind", " actually no cancel that", " wait don't", " no forget it", " scratch that"})
		case 4:
			target = b + " " + pick(r, richWords['q']) + " my " + first
		default:
			form = strings.ReplaceAll(pick(r, declinedForms), "Y", b)
		}
	}
	e.Text = strings.ReplaceAll(form, "X", target)
	if r.Intn(3) == 0 {
		e.Text = pick(r, fillers) + " " + e.Text
	}
	if r.Intn(4) == 0 {
		e.Text = pick(r, []string{"sorry to bother you", "hey there", "just a second", "okay so", "one more thing", "excuse me"}) + " " + e.Text
	}
	if r.Intn(5) == 0 {
		e.Text += pick(r, []string{" thanks", " okay", " if that makes sense"})
	}
	return e
}

// Reconsider generates a balanced stream for deciding whether to try an
// any-instance location search. Unknown means decline that specific action.
// Each pair has one positive in random order. Each block of 8192 is distinct.
func Reconsider(seed int64, n int) []Example {
	if n <= 0 {
		return nil
	}
	r := rand.New(rand.NewSource(seed))
	rows := make([]Example, n)
	seen := make(map[string]bool)
	var positive bool
	for i := range rows {
		if i%8192 == 0 {
			clear(seen)
		}
		if i%2 == 0 {
			positive = r.Intn(2) == 0
		} else {
			positive = !positive
		}
		for {
			e := reconsiderTurn(r, positive)
			if !seen[e.Text] {
				rows[i] = e
				seen[e.Text] = true
				break
			}
		}
	}
	return rows
}
