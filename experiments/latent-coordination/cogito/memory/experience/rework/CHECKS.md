# Checking the reviewers' examples

These follow-up probes were run in a separate directory using the same restricted Go judge and archived declarations. They were chosen after seeing the reviews. They did not contribute to training, acceptance, rework counts or the frozen regression suite. The labels below are the public IDs from [cases.json](cases.json).

## d01 · Tag length

Both first drafts passed the original regression tests. The ordinary verifier noted that a Unicode case conversion could shorten a value below the byte limit. A separate check repeated the Kelvin sign with counts on either side of the limit.

```go
func TestRepair(t *testing.T) {
    if len(ParseProfileTags("tags="+strings.Repeat("K", 17))) != 0 {
        t.Error("accepted a 51-byte tag")
    }
    if len(ParseProfileTags("tags="+strings.Repeat("K", 16))) != 1 {
        t.Error("lost a 48-byte tag")
    }
}
```

The ordinary first submission accepted the 51-byte tag. Its second submission and the assisted first submission passed both checks. One example cannot establish causation.

## d08 · Nested examples in help text

Both third submissions passed the original regression suite. Each independent verifier still found a distinct issue with nested examples. We tested both final drafts and the reference against both objections with neutral alias names.

```go
func TestRepair(t *testing.T) {
    nested := "  --model 'Legacy' (e.g. 'Alpha' (e.g. 'Beta') or 'Gamma')"
    scoped := "--model (options (e.g. 'alpha') or default 'wrong')"
    if got := fmt.Sprint(parseClaudeHelpModelAliases(nested)); got != "[alpha beta gamma]" {
        t.Errorf("nested examples returned %s", got)
    }
    if got := fmt.Sprint(parseClaudeHelpModelAliases(scoped)); got != "[alpha]" {
        t.Errorf("example scope returned %s", got)
    }
}
```

| Submission | Nested examples | Example scope |
| --- | --- | --- |
| Expected by the follow-up tests | alpha beta gamma | alpha |
| Ordinary third submission | beta | alpha |
| Assisted third submission | alpha beta gamma | alpha wrong |
| Reference | alpha beta | alpha |

The reference also failed a probe. The original behavioral brief did not spell out nested examples, so the reviewers' interpretation was stricter than the reference. Both assignments remain noncompletions under the original requirement for independent approval.
