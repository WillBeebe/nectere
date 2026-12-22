package main

import (
	"reflect"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

func TestFoldsJoinByGoalAndPreserveTeacherOrder(t *testing.T) {
	all := []freeform.Lesson{{Goal: "school"}, {Goal: "a"}, {Goal: "b"}, {Goal: "c"}, {Goal: "d"}}
	labels := []label{{"d", "unrelated"}, {"c", "review"}, {"b", "unrelated"}, {"a", "review"}}
	family, err := join(all[:1], all[1:], labels)
	if err != nil {
		t.Fatal(err)
	}
	original := slices.Clone(all)
	for _, tc := range []struct {
		goal  string
		whole bool
		want  []freeform.Lesson
	}{
		{"a", true, []freeform.Lesson{original[0], original[2], original[4]}},
		{"b", true, []freeform.Lesson{original[0], original[1], original[3]}},
		{"b", false, []freeform.Lesson{original[0], original[1], original[3], original[4]}},
	} {
		got := fold(all, family, tc.goal, tc.whole)
		if !reflect.DeepEqual(got, tc.want) || !reflect.DeepEqual(all, original) {
			t.Fatalf("excluding %q, whole family %t: got %v, original data now %v", tc.goal, tc.whole, got, all)
		}
	}
}

func TestJoinRejectsAmbiguousOrIncompleteLabels(t *testing.T) {
	school := []freeform.Lesson{{Goal: "school"}}
	rows := []freeform.Lesson{{Goal: "a"}}
	for _, labels := range [][]label{
		nil, {{"a", ""}}, {{"a", "review"}, {"a", "design"}},
		{{"a", "review"}, {"extra", "design"}}, {{"a", "review"}, {"school", "design"}},
	} {
		if _, err := join(school, rows, labels); err == nil {
			t.Fatalf("accepted labels %v", labels)
		}
	}
	if _, err := join(school, school, []label{{"school", "review"}}); err == nil {
		t.Fatal("accepted school overlap")
	}
}
