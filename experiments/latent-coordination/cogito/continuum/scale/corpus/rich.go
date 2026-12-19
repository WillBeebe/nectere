// Rich adds conversational paraphrases and explicit updates to the original
// training stream. Each shuffled block retains eleven of twenty original
// examples in order. Growing the stream preserves its prefix for a fixed seed.
package corpus

import (
	"math/rand"
	"strings"
)

func Rich(seed int64, n int) []Example {
	if n <= 0 {
		return nil
	}
	original := Generate(seed, 11*((n+19)/20))
	rng := rand.New(rand.NewSource(seed ^ 0x73656564))
	var choices []family
	for _, f := range richFamilies {
		for i := 0; i < f.weight; i++ {
			choices = append(choices, f)
		}
	}
	out := make([]Example, n)
	var order []int
	for i := range out {
		if i%20 == 0 {
			order = rng.Perm(20)
		}
		if order[i%20] < 11 {
			out[i], original = original[0], original[1:]
			continue
		}
		f := choices[rng.Intn(len(choices))]
		out[i] = richTurn(rng, f.op, pick(rng, f.patterns))
	}
	return out
}

// Same S/O/E/D notation as Generate, plus T for explicit times. Link each
// destination with a compatible spatial preposition. D spans are context,
// abandoned starts, or prior states, never inferred labels.
var richFamilies = []family{
	group("locate", 22, `
my Sx used to be Dp the Db but now it is Ep the Ob
i moved my Ss from the Db and left them Ep the Ob
i took my Sx out of the Db and put it Ep the Ob
my Ss were Dp the Db earlier now they are Ep the Ob
i found my Sx Dp the Db and put it back Ep the Ob
i picked up my Ss from the Db and left them Ep the Ob
i brought the Sx home from the Db and put it Ep the Ob
after clearing the Db i set the Sx down Ep the Ob
i checked the Db first and finally found my Sx Ep the Ob
after looking Dp the Db i spotted my Ss Ep the Ob
i searched the Db then the Db before finding my Sx Ep the Ob
the Sx was with Dn but now it is Ep the Ob
Dn brought back the Ss so i put them Ep the Ob
Dn had the Sx earlier but i have since put it Ep the Ob
my Sx is Ep the Ob now it used to be Dp the Db
the Ss are Ep the Ob now not Dp the Db anymore
my Sx is Ep the Ob not the Db
the Sx is no longer Dp the Db it is Ep the Ob now
my Ss are Dp the Db Dq Ep the Ob
i put my Sx Dp the Db Dq Ep the Ob
my Sx is Ep the Db Dq the Ob
i left the Ss Ep the Db Dq the Ob
i tucked my Dx Dq my Sx Ep the Ob
the Ss are Dp the Db Dq they are Ep the Ob
Tt i put the Sx Ep the Ob
Dn put my Ss Ep the Ob Tt
i left the Sx Ep the Ob Tt
i had the Sx Dp the Db earlier but Tt i left it Ep the Ob
the Sx is tucked away Ep my Ob
my Ss are right there Ep the Ob
the last place i left the Sx was Ep the Ob
in case you need my Sx it is Ep the Ob
as for my Ss i keep them Ep the Ob
Ep the Ob is where i left my Sx
Ep the Ob is where the Ss are
the Sx you asked about is Ep the Ob
i finally remember putting the Sx Ep the Ob
for safekeeping i put the Ss Ep the Ob
i just got home and left my Sx Ep the Ob
`),
	group("has", 9, `
Dn had the Ox before but Sn has it now
the Os were with Dn earlier now they are with Sn
Sn has my Ox now Dn had it before
my Ox is no longer with Dn it is with Sn
the Ox is with Sn now not Dn
i took my Os out of the Db and left them with Sn
the Ox was Dp the Db now Sn has it
Dn used to hold the Os but Sn is looking after them now
my Ox is with Dn Dq with Sn
Dn Dq Sn has the Os now
Sn has my Dx Dq my Ox
i left my Ox with Sn Tt
Tt Sn had my Os
Tt i left the Os with Sn
the person holding my Ox is Sn
the one who has my Os is Sn
as of now Sn is looking after my Ox
Sn picked up my Ox and still has it
Sn is hanging on to my Os for me
Sn has my Ox for the time being
Si still have the Ox with me
Si took my Os along with me
`),
	group("give", 7, `
after lunch Sn Dg En the Ox
Tt Sn Dg the Os to En
Sn Dg the Ox to En Tt
the Ox went from Sn to En
En got the Ox from Sn Tt
En borrowed the Ox from Sn
the Os were handed to En by Sn
Sn gave the Ox back to En after work
Sn Dg the Ox to Dn Dq to En
Sn Dg Dn Dq En my Os
Dn Dq Sn Dg the Ox to En
Sn gave En the Dx Dq the Ox
Tt Si Dg En the Ox
Si Dg the Os to En Tt
Si took the Ox out of the Db and handed it to En
Sn finally returned my Os to En
Sn handed my Ox to En not Dn
Sn was going to Dv Dn the Ox but gave it to En instead
`),
	group("plan", 6, `
Tu Sn will Dv En the Ox
Tu Si am going to Dv the Os to En
Sn is going to Dv En the Os Tu
Si will Dv the Ox to En Tu
Sn promised En the Ox Tu
Sn made plans to Dv the Os to En
Si decided to Dv En the Ox
Sn agreed to Dv the Ox to En Tu
Sn will Dv the Ox to Dn Dq to En
Sn will Dv Dn Dq En the Os
Sn plans to Dv En the Dx Dq the Ox
Sn will Dv the Ox to En not Dn
the plan is for Sn to Dv En my Os
once we meet Sn will Dv the Ox to En
Si will Dv En the Ox after work
`),
	group("relation", 5, `
Sn is the name of Or Ek
the name of Or Ek is Sn
On's Ek goes by Sn
Or Ek goes by Sn
Sn is the Ek of Dn Dq On
Or Ek is Dn Dq Sn
Sn is Or Dk Dq Ek
Sn is On's Dk Dq Ek
Or Ek is Sn not Dn
Sn is the person i mentioned as Or Ek
in case you were wondering Sn is On's Ek
the person i called Or Ek is Sn
`),
	group("where", 15, `
do you remember where i left my Sx
can you remind me where my Ss are
could you tell me where i put the Sx
could you check where the Ss are for me
any idea where my Sx went
do you happen to know where the Sx is
where on earth did i leave my Ss
where exactly did i put my Sx
where did i say i put the Sx
where did i tell you i left my Ss
which place did i leave the Sx in
what is the current location of the Sx
what was the last place i left the Ss
where would i find my Sx
can you help me locate the Ss
help me remember where i left the Sx
remind me again where the Ss are
do you know the location of my Sx
i cannot remember where i put the Ss
i forgot where i put the Sx
i need to find my Ss
i have been looking everywhere for my Sx
i am looking for my Sx where is it
my Ss where did i put them
my Sx where did i leave it again
the Sx where is it now
the Ss do you know where they are
i checked the Db where are my Ss
i looked Dp the Db already where is my Sx
i cannot find my Ss Dp the Db where are they
where did Dn say the Sx was
where is my Dx Dq my Sx
where did i leave the Ds Dq the Ss
i need my Dx Dq can you find my Sx
where did i leave the Sx Tt
Tt where did i put my Ss
`),
	group("where", 3, `
find me a Sx
find a Sx for me
where can i find a Sx
where is a Sx
can you find me a Sx
help me locate a Sx
where should i look for a Sx
do you know where i could find a Sx
`),
	group("who", 6, `
who did i leave the Sx with
who is looking after my Ss
can you remind me who has my Sx
who did i say had the Sx
do you remember who took my Ss
who is hanging on to the Sx for me
who currently has the Ss
who did Dn hand the Sx to
who has the Dx Dq the Sx
what is the name of Sr Ek
do you remember the name of Sn's Ek
can you tell me who Sr Ek is
who is the Ek of Sn again
who is Sn's Dk Dq Ek
`),
	group("what", 3, `
tell me what is inside the Sb
what did i leave Dp the Sb
do you remember what Sn has
what do you know about my Sx
what can you recall about the Ss
can you list what is in the Sb
tell me what Sn is holding
what did i leave with Sn
`),
	group("history", 4, `
where was my Sx before that
where did my Ss used to be
who had the Sx before Dn
can you tell me the history of my Ss
show me the earlier locations of my Sx
where was the Sx before it was Dp the Db
where were the Ss before i moved them
where was my Sx Tt
who had the Ss Tt
what do you remember about the history of my Sx
trace the history of my Sx
`),
	group("why", 2, `
how did you know that
why do you think so
how do you know where my Ss are
what makes you think the Sx is there
why are my Ss Dp the Db
what is the source for that
`),
	group("unknown", 23, `
please do not record that my Dx is Dp the Db
do not remember that Dn has my Ds
do not forget about the Dx
do not undo that
my Dx is not Dp the Db anymore
i no longer keep my Ds Dp the Db
Dn never put the Dx Dp the Db
i thought the Dx was Dp the Db but it was not
i did not leave my Ds with Dn
Dn no longer has the Dx
Dn did not give the Dx to Dn
Dn will not Dv Dn the Ds
i never said that Dn was my Dk
i am not saying my Dx is Dp the Db
it is not true that Dn has my Ds
i cannot confirm that the Dx is Dp the Db
my Dx might still be Dp the Db
i think i left my Ds Dp the Db
i may have put the Dx Dp the Db
i guess Dn has my Dx
i am pretty sure my Ds are Dp the Db
i could be wrong but Dn has the Dx
maybe Dn will Dv Dn my Dx
Dn probably gave Dn the Ds
if i put the Dx Dp the Db would i remember
suppose Dn gave the Dx to Dn
i was going to give my Dx to Dn but changed my mind
i almost put my Dx Dp the Db
my Dx is either Dp the Db or Dp the Db
i left my Ds with Dn or maybe Dn
i gave the Dx to Dn Dq was it Dn
i left my Dx Dp the Db Dq i am not sure
was the Dx Dp the Db or Dp the Db
is my Dx still Dp the Db
did i leave my Ds with Dn
can you check if Dn has my Dx
are you sure Dn is my Dk
can you tell Dn to give my Dx to Dn
Dn has the Dx and the Ds
Dn has my Dx and i left my Ds Dp the Db
my Dx is Dp the Db and my Ds are Dp the Db
where is the Dx and who has my Ds
my Dx is Dp the Db Dq
the Ds are Dp the Db Dq they are
i took my Dx out of the Db and put it
i put my Ds Dp the
my Dx used to be Dp the Db but now
Dn had the Dx but now it is with
Dn gave the Dx to Dn Dq
i am going to give my Dx
Dn is my
can you remind me where i left my
do you remember who has the
where did i put it
who has them
i moved it Dp the Db
they are right Dp the Db
put it back where it was
remind me to buy a new Dx
can you call Dn
tell me a story about Dn
what should i do with my Dx
i need a new Dx
i saw Dn at the station
remove every trace of my journal
forget everything except the Dx
delete all records about Dn
`),
}

var journalPhrases = strings.Split("just a quick update|a note for later|one more thing|before i forget|while i remember|let me get this straight|speaking of that|oh and|listen|well actually|um so|by the way|as i was saying|just to be clear|wait a second|all right so|right so|going back to that|quick question|just checking", "|")
var richWords = map[byte][]string{
	'q': strings.Split("no wait|no actually|sorry i mean|scratch that|wait make that|correction|sorry|no sorry|i meant|wait no|actually|or rather|let me correct that", "|"),
	'n': strings.Fields("sofie bruno yasmine ned abi kofi arjun tana taylor rafael claire rina malcolm reese ines mason elise tara roman zane emilia harper april joel imani tony daphne rohan leon nadia phoebe louisa morgan adrian rose benji"),
	'x': strings.Split("access badge|pencil case|case for my glasses|pocket watch|train pass|insurance card|notepad|boarding pass|camera lens|phone cable|flash drive|bike lock|tool kit|recipe book|prescription|spare key|headset|earbud case|work permit|wedding ring|garage remote|coffee flask|wallet|key ring|luggage tag|passport holder|sketch pad|charger cable|rain jacket", "|"),
	's': strings.Split("apartment keys|office keys|reading glasses|train tickets|bike lights|car documents|ear plugs|house keys|wool gloves|headphones|spare batteries|receipts|bank cards|flight tickets|hiking boots|earrings|safety glasses|work papers|paint brushes", "|"),
	't': strings.Split("this morning|yesterday|today|last night|this afternoon|on tuesday|last thursday|last sunday|on friday|last wednesday", "|"),
	'u': strings.Split("next sunday|tomorrow|next monday|tonight|next friday|next wednesday", "|"),
}
var containers = strings.Split("blue bag|green bag|coat pocket|front pocket|office drawer|suit pocket|side compartment|school bag|gym bag|desk drawer|backpack|laundry basket|glove compartment|drawer by the bed|kitchen drawer|tool chest|hall cabinet|red box|attic|storage bin|linen closet|suitcase|locker|car|garage|office|kitchen|bathroom|study", "|")
var surfaces = strings.Split("dresser|kitchen counter|bookcase|desk|nightstand|bedside table|front seat|sofa|dining table|window ledge|workbench|top shelf|coffee table|hall table|bench|bookshelf", "|")

func richPhrase(r *rand.Rand, kind byte) string {
	if alt := richWords[kind]; len(alt) > 0 && (kind == 'q' || r.Intn(2) == 0) {
		return pick(r, alt)
	}
	if kind == 'b' {
		return pick(r, containers)
	}
	return phrase(r, kind)
}

func richTurn(r *rand.Rand, op, form string) Example {
	for range 96 {
		e := Example{Op: op}
		parts := strings.Fields(form)
		place := ""
		used := map[string]bool{}
		valid := true
		for i, w := range parts {
			if w[0] < 'A' || w[0] > 'Z' {
				continue
			}
			k := w[1]
			var value string
			switch {
			case k == 'p':
				value = pick(r, []string{"in", "in", "inside", "on", "on", "under", "near", "behind", "beside", "next to", "in front of"})
				place = pick(r, surfaces)
				if value == "in" || value == "inside" {
					place = pick(r, containers)
				}
			case k == 'b' && place != "":
				value, place = place, ""
			default:
				value = richPhrase(r, k)
			}
			if strings.ContainsRune("nxsbk", rune(k)) {
				if used[value] {
					valid = false
					break
				}
				used[value] = true
			}
			// The article is spoken context and never part of the copied noun.
			if i > 0 && parts[i-1] == "a" && strings.Contains("aeiou", value[:1]) {
				parts[i-1] = "an"
			}
			switch w[0] {
			case 'S':
				e.Subject = value
			case 'O':
				e.Object = value
			case 'E':
				e.Extra = value
			case 'T':
				e.Time = value
			}
			parts[i] = value + w[2:]
		}
		if !valid {
			continue
		}
		e.Text = strings.Join(parts, " ")
		if r.Intn(3) == 0 {
			e.Text = pick(r, journalPhrases) + " " + e.Text
		}
		if r.Intn(8) == 0 {
			e.Text = pick(r, fillers) + " " + e.Text
		}
		// Reject repeated copy targets across old and new states, even when
		// one item is a substring of a longer phrase. Possessives add a token.
		text := " " + strings.ReplaceAll(e.Text, "'s", " 's") + " "
		if strings.Count(text, " ") > 33 {
			continue
		}
		for _, span := range []string{e.Subject, e.Object, e.Extra, e.Time} {
			if span != "" && strings.Count(text, " "+span+" ") != 1 {
				valid = false
				break
			}
		}
		if valid {
			return e
		}
	}
	panic("cannot generate unique rich spans: " + form)
}
