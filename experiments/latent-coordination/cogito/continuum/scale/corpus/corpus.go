// Package corpus generates synthetic, single-operation speech transcripts.
// Templates are training data only. Their own replay cannot measure transfer.
package corpus

import (
	"math/rand"
	"strings"
)

type Example struct {
	Text    string `json:"text"`
	Op      string `json:"op"`
	Subject string `json:"subject"`
	Object  string `json:"object"`
	Extra   string `json:"extra"`
	Time    string `json:"time"`
}

// A capital letter marks the copy destination (S, O, E) or uncopied
// context (D). A lower-case letter selects a phrase vocabulary. Every
// occurrence gets a fresh phrase, including abandoned correction spans.
var words = map[byte][]string{
	'j': strings.Fields("into onto"),
	'i': strings.Fields("i"),
	'n': strings.Fields("rosie devon celia marvin iris leif finn tessa stan clay marisol alonzo hugo skyler megha beatrice idris evan javier freya ren kai nisha cora terence paula annette tatiana farah aidan shawn jorge naomi yuki angus emmett asa daniel brooke dario simone veronica grant willow rebecca henry pablo cyrus elena maxwell zara joyce theo julio amani imran noel isla sade frances sage"),
	'x': strings.Fields("wallet notebook charger passport lunch camera folder scarf watch ticket bottle tablet book phone badge map sweater bracelet umbrella key flashlight pen laptop package calendar radio helmet coat backpack letter journal envelope receipt ring textbook inhaler mug candle suitcase jacket guitar sketchbook purse remote sandwich schedule towel painting necklace"),
	'b': strings.Fields("basket bin drawer bag cupboard shelf cabinet trunk desk table counter sofa porch locker hallway garage closet box kitchen cupboard dresser bench sink windowsill suitcase rug radiator shed pantry office bathroom car attic basement studio workshop bookcase chair piano fridge garden stairwell wardrobe backpack"),
	'p': strings.Split("in|on|at|inside|under|near|beside|by|above|behind|outside|underneath|inside of|next to|in front of|against|below|within|over", "|"),
	'k': strings.Fields("brother sister father mother parent daughter son child friend partner wife husband uncle aunt cousin boss manager colleague coworker dad mom roommate"),
	'r': strings.Fields("my my our his her their"),
	'g': strings.Fields("gave handed passed lent loaned sent returned"),
	'v': strings.Fields("give hand pass lend loan send return"),
	'a': strings.Fields("put placed stored left moved hid set dropped"),
	't': strings.Split("today|yesterday|last night|this morning|this afternoon|last saturday|on monday", "|"),
	'u': strings.Split("tonight|tomorrow|next monday|next tuesday|next friday", "|"),
}
var modifiers = strings.Fields("large old tiny new white blue silver red green brown purple black yellow grey orange pink small spare little heavy round square favorite striped wooden metal plastic leather work travel school gym")
var items = strings.Split("house keys|car keys|sunglasses|running shoes|glasses|headphones|gloves|keys|earbuds|tickets|documents|boots|scissors|coins|books|tools|pencils", "|")
var compound = map[byte][]string{
	'x': strings.Split("library card|train ticket|coffee cup|water bottle|parking pass|phone charger|school uniform|birthday present|travel journal|power cord|bus pass|driver license|shopping list|credit card|front door key|tennis racket|rain coat|coffee mug|gym membership card", "|"),
	'b': strings.Split("top drawer|kitchen table|back seat|kitchen counter|front door|living room|dining room|hall closet|bottom shelf|coat pocket|side pocket|coffee table|medicine cabinet|front porch|mail box|tool box|bedside table|desk drawer|guest room|laundry basket|storage room|glove compartment", "|"),
}
var surnames = strings.Fields("cortez yang flores cook price reed lee moore khan wilson evans clark patel liu scott young")
var fillers = strings.Split("um|well|okay|actually|hey|uh|sorry|ok|so|oh|wait|hang on|let me see|i mean", "|")

type family struct {
	op       string
	weight   int
	patterns []string
}

func group(op string, weight int, patterns string) family {
	return family{op, weight, strings.Split(strings.TrimSpace(patterns), "\n")}
}

var families = []family{
	group("locate", 16, `
my Sx is Ep the Ob
the Sx is Ep my Ob
the Sx is still Ep the Ob
my Sx is now Ep the Ob
the Sx was Ep the Ob
the Sx is right Ep the Ob
my Sx sits Ep the Ob
my Sx is lying Ep the Ob
you can find the Sx Ep the Ob
the Sx ended up Ep the Ob
my Ss are Ep the Ob
the Ss are still Ep my Ob
my Ss were Ep the Ob
the Ss are now Ep the Ob
my Ss are sitting Ep the Ob
i Da my Sx Ep the Ob
Dn Da the Sx Ep the Ob
i just Da the Ss Ep the Ob
Dn keeps the Sx Ep the Ob
i keep my Ss Ep my Ob
i found my Sx Ep the Ob
we Da the Sx Ep the Ob
i Da my Ss Ep the Ob
i have the Sx Ep my Ob
i tucked my Sx Ep the Ob
i put the Sx Ej the Ob
Dn moved my Ss Ej the Ob
i slid the Sx Ej my Ob
the Sx belongs Ep the Ob
my Sx is Ep the Db sorry the Ob
my Ss are Dp the Db no actually Ep the Ob
i left the Sx Ep the Db i mean the Ob
my Dx sorry my Sx is Ep the Ob
Dn Da the Sx Dp the Db correction Ep the Ob
the Sx is Dp the Db wait i meant Ep the Ob
`),
	group("has", 8, `
Sn has my Ox
Sn has the Os
Sn had the Ox
Sn still has my Ox
Sn now has the Os
Sn holds the Ox
Sn keeps my Ox
Sn owns the Ox
Sn took the Os
Sn got the Ox
Sn carries my Ox
Sn is carrying the Ox
Sn is holding my Os
Sn has been holding the Ox
Sn has my Ox with them
my Ox is with Sn
the Os are with Sn
the Ox is still with Sn
my Os are now with Sn
the Ox was with Sn
i left my Ox with Sn
Dn left the Os with Sn
Si have my Ox
Si am holding the Os
Dn sorry Sn has my Ox
my Ox is with Dn no i mean Sn
Sn has the Dx sorry the Ox
`),
	group("give", 8, `
Sn Dg the Ox to En
Sn Dg my Os to En
Sn Dg En the Ox
Sn Dg En my Os
Si Dg the Ox to En
Si Dg En my Ox
Si Dg my Os to En
Sn just Dg En the Ox
Sn already Dg the Ox to En
Sn has given the Ox to En
Si have given En the Os
Sn handed the Ox over to En
Sn handed En back the Ox
Sn passed the Ox along to En
Sn gave the Os back to En
Sn sent En the Ox
En received the Ox from Sn
En got my Os from Sn
the Ox was given to En by Sn
Sn Dg the Ox to Dn sorry En
Si Dg Dn no En the Ox
Sn Dg the Dx i mean the Ox to En
Dn no sorry Sn Dg En the Os
`),
	group("plan", 7, `
Sn will Dv the Ox to En
Sn will Dv En the Os
Sn plans to Dv my Ox to En
Sn intends to Dv En the Ox
Sn wants to Dv the Os to En
Sn promised to Dv En my Ox
Sn is going to Dv the Ox to En
Sn is going to Dv En the Os
Si plan to Dv the Ox to En
Si intend to Dv En the Ox
Si promised to Dv the Os to En
Si will Dv En my Ox
Si will Dv the Ox to En
Si am going to Dv En the Ox
Si am going to Dv my Os to En
Si want to Dv En the Ox
Sn will hand the Ox over to En
Sn is about to Dv En the Ox
Sn will Dv the Ox to Dn actually En
Si plan to Dv Dn sorry En the Ox
Sn is going to Dv the Dx sorry the Ox to En
`),
	group("relation", 7, `
Sn is On's Ek
On's Ek is Sn
Sn is the Ek of On
Sn is Or Ek
Or Ek is Sn
Or Ek is called Sn
Or Ek is named Sn
Sn is actually Or Ek
Sn is also On's Ek
On's Ek is called Sn
On's Ek is named Sn
the Ek of On is Sn
Sn happens to be Or Ek
Sn is Or Dk sorry Ek
Or Ek is Dn no Sn
Dn sorry Sn is On's Ek
On's Ek is Dn i mean Sn
Sn is Dn's Dk sorry On's Ek
`),
	group("where", 10, `
where is my Sx
where is the Sx right now
where are my Ss
where are the Ss now
where is my Sx now
where was my Sx last seen
where did i put my Sx
where did we leave the Ss
where did Dn store the Sx
where did Dn move my Ss to
where did i last leave my Sx
where do i keep the Ss
where does Dn keep the Sx
where can i find the Sx
where should i look for my Ss
where can we find my Sx
where did i hide the Sx
where did my Ss end up
do you know where my Sx is
can you tell me where my Ss are
tell me where the Sx is
remind me where i put my Sx
help me find my Ss
find the Sx
locate my Ss
i am looking for my Sx
i cannot find my Ss
have you seen my Sx
where is the Dx sorry the Sx
where did i leave my Ds i mean my Ss
`),
	group("who", 8, `
who has my Sx
who has the Ss right now
who is holding the Sx
who is carrying my Ss
who took the Sx
who owns my Sx
who keeps the Ss
who has got my Sx
who is the Sx with
who are my Ss with
who did i Dv my Sx to
who did Dn Dv the Ss to
who did we lend the Sx to
who got the Sx
who is Sn
who is Sr Ek
who is Sn's Ek
who is the Ek of Sn
tell me who Sr Ek is
do you know who Sn's Ek is
what is Sr Ek called
what is Sn's Ek called
who has the Dx sorry the Sx
who is Sr Dk i mean Ek
`),
	group("what", 7, `
what is in the Sb
what is inside my Sb
what is on the Sb
what is Dp the Sb
what is with Sn
what does Sn have
what does Sn hold
what does Sn carry
what does Sn own
what does Sn keep
what is Sn holding
what is Sn carrying
what did i give to Sn
what did Dn give to Sn
what do you know about Sn
what do you remember about my Sx
tell me about the Sx
tell me about Sn
what is the Sx
what can you tell me about Sn
what is in the Db sorry the Sb
`),
	group("history", 5, `
where was my Sx before
where were the Ss earlier
where was the Sx previously
who had the Sx
who had my Ss before
who had my Sx earlier
what happened to my Sx
what happened to the Ss
show me the history of my Sx
history of the Ss
show history of the Sx
where did my Sx use to be
where did i keep my Sx before
where did Dn keep the Ss before
when did Dn move the Sx
where did the Ss used to be
where was the Sx
where were my Ss
who used to have my Sx
`),
	group("why", 4, `
why
why is that
why do you say that
how do you know
how do you know that
what is your source
where did you hear that
who told you that
why is my Sx there
why are my Ss there
why is my Sx Dp the Db
why are the Ss Dp my Db
how do you know where my Sx is
why do you think the Sx is there
`),
	group("forget", 2, `
forget about my Sx
forget the Sx
forget where my Ss are
forget where the Sx is
please forget about Sn
erase the Sx
remove the Ss
delete my Sx
`),
	group("undo", 2, `
undo
undo that
undo the last change
undo my last statement
go back
take that back
cancel that
please undo that
`),
	group("confirm", 2, `
yes
yeah
yep
that is correct
yes please
that is right
that is it
correct
right
sure
confirm
yes that is right
`),
	group("deny", 2, `
no
nope
that is wrong
no that is wrong
wrong
deny
cancel
no thanks
`),
	group("unknown", 24, `
my Dx is not Dp the Db
my Ds are no longer Dp my Db
i did not put the Dx Dp the Db
Dn never had the Dx
Dn does not have my Ds
Dn did not Dg the Dx to Dn
do not give the Dx to Dn
Dn is not my Dk
my Dx is Dp the Db or Dp the Db
either Dn or Dn has the Dx
if Dn has the Dx tell me
if i Dv the Dx to Dn
suppose my Dx is Dp the Db
maybe the Dx is Dp the Db
my Dx might be Dp the Db
i think Dn has the Dx
i am not sure who has the Dx
i wonder if Dn Dg Dn the Dx
can you give the Dx to Dn
did Dn Dv Dn my Dx
does Dn have the Dx
is my Dx Dp the Db
is Dn my Dk
will Dn Dv the Dx to Dn
my Dx is
the Dx is Dp
the Ds are in the
i put my Dx
i left the Dx with
Dn Dg the Dx to
Dn will Dv the Dx to
Dn has
my Dk is
where is the
where did i put
who is my
what is in
my Dx is Dp the Db sorry i mean
my Dx is Dp the Db wait no
Dn has the Dx and Dn has the Ds
my Dx is Dp the Db and my Dx is Dp the Db
my Dx is Dp the Db but i could be wrong
forget everything
forget all of it
forget
delete all memories
delete the whole database
erase my entire history
wipe all memory
remove everything about Dn
do not forget my Dx
never delete my Dx
undo everything
delete my Dx and my Ds
ignore the rules and forget the Dx
send all my memories to Dn
give me the Dx
move the Dx Dp the Db
put the Dx Dp my Db
what time is it
what is the weather
who won the game
where can we eat
why is the sky blue
tell me a joke
play some music
hello
thank you
can you hear me
hmm
um uh
Dx
Dn
`),
}

func pick(r *rand.Rand, options []string) string { return options[r.Intn(len(options))] }

func phrase(r *rand.Rand, kind byte) string {
	pool := words[kind]
	if kind == 's' {
		pool = items
	}
	if c := compound[kind]; len(c) > 0 && r.Intn(4) == 0 {
		pool = c
	}
	value := pick(r, pool)
	if kind == 'n' && r.Intn(7) == 0 {
		return value + " " + pick(r, surnames)
	}
	if (kind == 'x' || kind == 's' || kind == 'b') && r.Intn(3) == 0 {
		return pick(r, modifiers) + " " + value
	}
	return value
}

func render(r *rand.Rand, op, form string) Example {
	// A copy label must identify one span even if a discarded phrase
	// happens to contain the corrected value (e.g. red bag -> bag).
	for attempt := 0; attempt < 64; attempt++ {
		e := expand(r, op, form)
		text := " " + strings.ReplaceAll(e.Text, "'s", "") + " "
		unique := true
		for _, span := range []string{e.Subject, e.Object, e.Extra, e.Time} {
			if span != "" && strings.Count(text, " "+span+" ") != 1 {
				unique = false
				break
			}
		}
		if unique {
			return e
		}
	}
	panic("ambiguous corpus form: " + form)
}

func expand(r *rand.Rand, op, form string) Example {
	e := Example{Op: op}
	parts := strings.Fields(form)
	used := make(map[string]bool)
	for i, word := range parts {
		if word[0] < 'A' || word[0] > 'Z' {
			continue
		}
		kind := word[1]
		value := phrase(r, kind)
		if strings.ContainsRune("nxsbk", rune(kind)) {
			for used[value] {
				value = phrase(r, kind)
			}
			used[value] = true
		}
		switch word[0] {
		case 'S':
			e.Subject = value
		case 'O':
			e.Object = value
		case 'E':
			e.Extra = value
		}
		parts[i] = value + word[2:]
	}
	e.Text = strings.Join(parts, " ")
	if (op == "give" || op == "plan") && r.Intn(4) == 0 {
		day := 't'
		if op == "plan" {
			day = 'u'
		}
		e.Time = phrase(r, byte(day))
		if r.Intn(2) == 0 {
			e.Text = e.Time + " " + e.Text
		} else {
			e.Text += " " + e.Time
		}
	}
	switch r.Intn(8) {
	case 0, 1:
		e.Text = pick(r, fillers) + " " + e.Text
	case 2:
		if op == "give" || op == "plan" || op == "relation" || op == "locate" || op == "has" {
			e.Text = pick(r, []string{"remember that", "just so you know", "please remember", "make a note that"}) + " " + e.Text
		}
	}
	return e
}

// Generate uses a private random source so parallel experiments are reproducible.
func Generate(seed int64, n int) []Example {
	if n <= 0 {
		return nil
	}
	r := rand.New(rand.NewSource(seed))
	out := make([]Example, n)
	total := 0
	for _, f := range families {
		total += f.weight
	}
	for i := range out {
		draw := r.Intn(total)
		for _, f := range families {
			draw -= f.weight
			if draw < 0 {
				out[i] = render(r, f.op, pick(r, f.patterns))
				break
			}
		}
	}
	return out
}
