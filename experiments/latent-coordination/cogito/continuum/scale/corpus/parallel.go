package corpus

import (
	"math/rand"
	"strings"
)

var queryForms = append(append([]string{}, requestForms...), strings.Split(strings.TrimSpace(`
where can i find X
i could use X
please tell me where X is
is there X anywhere
anywhere around here i can get X
how can i get to X
show me the way to X
i need X
could you help me find X
where might there be X
has anyone seen X
do we have X nearby
where can i grab X
i am trying to track down X
where would you suggest i look for X
please locate X for me
which room has X
can i borrow X
help me get X
i have been searching for X
could i get directions to X
would you mind finding X
i am after X
where is there X
i want to know where X might be
is there X available
i could really do with X
if you can please help me locate X
`), "\n")...)

var earlyChoice = strings.Split("not|and not|but not|rather than|instead of|as opposed to|i do not want|not to be confused with|i am all set for|since i already have|i brought|i have|i already found|i have already got|i already own|i have got|i already grabbed|i already have|i no longer need|i don't need|i am not asking for", "|")
var lateChoice = append(append([]string{}, richWords['q']...), strings.Split("no|no i need|on second thought|i mean|sorry make that|change that to|actually i want|wait i need|sorry that should be|no make it|actually make it|no i meant|i meant to say|let me rephrase|i should say|i was wrong i need|no i want", "|")...)
var cancellation = strings.Split("cancel that|no never mind|actually never mind|cancel my request|ignore that|scratch that|on second thought forget it|i changed my mind never mind|don't bother|do not bother|i take that back|i no longer need it|stop|disregard that|i already found one|i found it|i have one already|never mind i have one|hold off|i am all set now|actually do not tell me|forget i asked|on second thought cancel|no thanks|please stop looking", "|")
var otherIntent = strings.Split(strings.TrimSpace(`
do not tell me where to get X
there is no need to find X
i am not asking where X is
i do not need X
avoid locating X
please don't look for X
never tell me where X is
i am not interested in X
what does X look like
what is X used for
when was X invented
tell me about X
how do i use X
can you explain X
who needs X
should i buy X
why would i need X
is X expensive
can you repair X
is X bigger than Y
i put X by Y
move X away from Y
remember X is in my bag
i have X with me
i found X already
i have already got X
i bought X yesterday
i will need X next month
i was asked to find X
can you remind me to get X
i am going to look for X
remember where X is
forget the location of X
i am deciding between X and Y
i used to need X
i lent X to my sister
i know where to find X
i think X is missing
someone said where can i find X
`), "\n")

// parallelTurn uses a paired distractor both before and after the target.
// A previous mention can be corrected, excluded or already fulfilled. Both
// labels can include the same location wording and the same item pairs.
func parallelTurn(r *rand.Rand, positive bool) Example {
	if r.Intn(4) == 0 {
		return reconsiderTurn(r, positive)
	}
	x, y := pick(r, reconsiderKinds), pick(r, reconsiderKinds)
	for y == x {
		y = pick(r, reconsiderKinds)
	}
	a, b := indefinite(x), indefinite(y)
	if r.Intn(5) == 0 {
		a = "any " + x
	}
	q := pick(r, queryForms)
	row := Example{Op: "unknown"}
	if positive {
		row.Op, row.Subject = "where", x
		switch r.Intn(10) {
		case 0, 1, 2:
			a = b + " " + pick(r, lateChoice) + " " + a
		case 3, 4:
			a += " " + pick(r, earlyChoice) + " " + b
		case 5:
			q = pick(r, []string{"i already have ", "i have ", "i don't want ", "i have no use for ", "i just found ", "i am done with ", "i was looking for ", "i am not looking for ", "forget about "}) + b + " " + pick(r, []string{"so ", "but ", "now ", "anyway ", ""}) + q
		case 6:
			q += pick(r, []string{" any will do", " it does not matter which", " any kind is fine", " any type will do", " if possible", " anywhere nearby", " i don't care which one"})
		}
	} else {
		switch r.Intn(10) {
		case 0, 1:
			a = pick(r, []string{"my", "his", "her", "our", "their", "that", "my missing", "the old", "the red", "my blue", "my own", "the specific", "my friend's"}) + " " + x
		case 2, 3:
			a += pick(r, []string{" or ", " as well as ", " and ", " alongside ", " and also ", " or maybe ", " and then "}) + b
		case 4, 5:
			q += " " + pick(r, cancellation)
		case 6:
			q = pick(r, []string{"do not ", "no need to ", "please don't ", "please avoid asking ", "stop asking ", "ignore my question ", "i did not ask ", "i am not asking ", "never "}) + q
		default:
			q = pick(r, otherIntent)
		}
	}
	text := strings.NewReplacer("X", a, "Y", b).Replace(q)
	if r.Intn(3) == 0 {
		text = pick(r, fillers) + " " + text
	}
	if r.Intn(5) == 0 {
		text = pick(r, []string{"good morning", "one more question", "excuse me", "can you help", "just wondering", "quick question"}) + " " + text
	}
	if r.Intn(4) == 0 {
		text += " " + pick(r, []string{"please", "right now", "thanks", "around here", "today", "if you can"})
	}
	row.Text = text
	return row
}

// Parallel returns balanced, deterministic training rows. Within each block
// of 16,384 examples all texts are unique and use the training catalog.
func Parallel(seed int64, n int) []Example {
	if n <= 0 {
		return nil
	}
	out := make([]Example, n)
	r := rand.New(rand.NewSource(seed))
	seen := map[string]bool{}
	var positive bool
	for i := range out {
		if i%16384 == 0 {
			clear(seen)
		}
		if i%2 == 0 {
			positive = r.Intn(2) == 0
		} else {
			positive = !positive
		}
		for {
			e := parallelTurn(r, positive)
			// Leave space for contractions expanded by the training tokenizer.
			if seen[e.Text] || len(strings.Fields(e.Text)) > 30 {
				continue
			}
			seen[e.Text] = true
			out[i] = e
			break
		}
	}
	return out
}
