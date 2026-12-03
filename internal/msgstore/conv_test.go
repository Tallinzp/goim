package msgstore

import (
	"errors"
	"regexp"
	"strings"
	"testing"
)

func TestSingleConvSortsTheUIDs(t *testing.T) {
	a, err := SingleConv("app", "bob", "alice")
	if err != nil {
		t.Fatal(err)
	}
	b, err := SingleConv("app", "alice", "bob")
	if err != nil {
		t.Fatal(err)
	}
	if a != "s:app:alice:bob" || b != a {
		t.Fatalf("SingleConv = %q and %q, want both s:app:alice:bob", a, b)
	}
}

func TestSingleConvRejects(t *testing.T) {
	for _, c := range []struct{ appid, a, b string }{
		{"app", "a", "a"},
		{"app", "a:b", "c"},
		{"", "a", "b"},
	} {
		if _, err := SingleConv(c.appid, c.a, c.b); !errors.Is(err, ErrBadRequest) {
			t.Errorf("SingleConv(%q, %q, %q) error = %v, want ErrBadRequest", c.appid, c.a, c.b, err)
		}
	}
}

func TestGroupConvForFormAndStability(t *testing.T) {
	got, err := GroupConvFor("app", "u1", "k")
	if err != nil {
		t.Fatal(err)
	}
	again, _ := GroupConvFor("app", "u1", "k")
	if again != got || !regexp.MustCompile(`^g:app:[0-9a-f]{24}$`).MatchString(got) {
		t.Fatalf("GroupConvFor = %q, then %q", got, again)
	}
	if _, err := ParseConv(got); err != nil {
		t.Fatalf("ParseConv(%q): %v", got, err)
	}
	otherCmid, _ := GroupConvFor("app", "u1", "k2")
	otherCreator, _ := GroupConvFor("app", "u2", "k")
	if otherCmid == got || otherCreator == got {
		t.Fatalf("GroupConvFor: %q, other cmid %q, other creator %q", got, otherCmid, otherCreator)
	}
	if _, err := GroupConvFor("a:b", "u1", "k"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("GroupConvFor(bad appid) error = %v, want ErrBadRequest", err)
	}
}

func TestParseConvRoundTrip(t *testing.T) {
	s, err := ParseConv("s:app.x:alice:bob")
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != "s:app.x:alice:bob" || s.AppID != "app.x" || s.Type != TypeSingle || s.UIDs != [2]string{"alice", "bob"} || s.Group != "" {
		t.Fatalf("ParseConv(single) = %+v", s)
	}
	gid, _ := GroupConvFor("app", "u1", "k")
	g, err := ParseConv(gid)
	if err != nil {
		t.Fatal(err)
	}
	if g.ID != gid || g.AppID != "app" || g.Type != TypeGroup || g.Group != strings.TrimPrefix(gid, "g:app:") || g.UIDs != [2]string{} {
		t.Fatalf("ParseConv(group) = %+v", g)
	}
}

func TestParseConvRejects(t *testing.T) {
	for _, id := range []string{
		"",
		"x:app:a:b",
		"s:app:bob:alice",
		"s:app:a:a",
		"s:app:a",
		"s::a:b",
		"g:app:XYZ",
		"g:app:" + strings.Repeat("AB", 12),
		"g:app:" + strings.Repeat("ab", 12) + ":x",
	} {
		if _, err := ParseConv(id); !errors.Is(err, ErrBadRequest) {
			t.Errorf("ParseConv(%q) error = %v, want ErrBadRequest", id, err)
		}
	}
}

func TestConvHas(t *testing.T) {
	s, _ := ParseConv("s:app:a:b")
	if !s.Has("a") || !s.Has("b") || s.Has("c") {
		t.Fatalf("single Has: a=%v b=%v c=%v", s.Has("a"), s.Has("b"), s.Has("c"))
	}
	gid, _ := GroupConvFor("app", "u1", "k")
	g, _ := ParseConv(gid)
	if g.Has("a") {
		t.Fatal("group Has(a) = true, want false")
	}
}
