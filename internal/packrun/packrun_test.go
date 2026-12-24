package packrun

import (
	"reflect"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

func manifest(members []string, skipped ...packmanifest.SkippedRecord) *packmanifest.Manifest {
	m := &packmanifest.Manifest{}
	for _, k := range members {
		m.Members = append(m.Members, packmanifest.MemberRecord{Type: "member", Key: k})
	}
	m.Skipped = skipped
	return m
}

func skip(key, reason string) packmanifest.SkippedRecord {
	return packmanifest.SkippedRecord{Type: "skipped", Key: key, Path: "/" + key, Reason: reason}
}

// Holes are what the base skipped and no run supplies, each with the
// newest record of its skip, in the base's order.
func TestHoles(t *testing.T) {
	unkeyed := packmanifest.SkippedRecord{Type: "skipped", Path: "/bad\x00name", Reason: "error"}
	ch := &Chain{Runs: []Run{
		{"p/", manifest([]string{"a"},
			skip("b", "error"), skip("c", "changed"), skip("d", "missing"), skip("e", "error"), unkeyed)},
		// patch 1 supplies b, and skips c again for another reason
		{"p.patch-1/", manifest([]string{"b"}, skip("c", "error"))},
		// patch 2 supplies e, and repeats the unkeyed skip
		{"p.patch-2/", manifest([]string{"e"}, unkeyed)},
	}}
	got := ch.Holes()
	want := []packmanifest.SkippedRecord{skip("c", "error"), skip("d", "missing"), unkeyed}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("holes:\n got %+v\nwant %+v", got, want)
	}

	// a run alone is its own skips
	alone := &Chain{Runs: ch.Runs[:1]}
	if n := len(alone.Holes()); n != 5 {
		t.Errorf("a run without patches has %d holes, want 5", n)
	}

	// a key the base packed and a later run skipped is not a hole
	odd := &Chain{Runs: []Run{
		{"p/", manifest([]string{"a"})},
		{"p.patch-1/", manifest(nil, skip("a", "error"))},
	}}
	if h := odd.Holes(); len(h) != 0 {
		t.Errorf("a member is reported as a hole: %+v", h)
	}
}

func TestPatchNumber(t *testing.T) {
	for _, tc := range []struct {
		prefix string
		n      int
		ok     bool
	}{
		{"p.patch-1/", 1, true},
		{"p.patch-12/", 12, true},
		{"p.patch-0/", 0, false},
		{"p.patch-01/", 0, false},
		{"p.patch-1", 0, false},
		{"p.patch-1/x/", 0, false},
		{"q.patch-1/", 0, false},
		{"p.patch-1234567890/", 0, false},
	} {
		n, ok := PatchNumber("p/", tc.prefix)
		if n != tc.n || ok != tc.ok {
			t.Errorf("PatchNumber(p/, %q) = %d, %v; want %d, %v", tc.prefix, n, ok, tc.n, tc.ok)
		}
	}
	if got := PatchPrefix("a/b/", 3); got != "a/b.patch-3/" {
		t.Errorf("PatchPrefix = %q", got)
	}
}

// Holes match inputs to members by name, not key: a name the base skipped
// is still a hole when another name has its label, and is filled by a
// patch member that holds it under a disambiguated key.  A duplicate is
// never a hole.
func TestHolesByName(t *testing.T) {
	b64 := func(s string) string { return packmanifest.EncodeIfDiffers(s, "") }
	literal := packmanifest.MemberRecord{Type: "member", Key: "x%01y"}
	encoded := packmanifest.SkippedRecord{Type: "skipped", Key: "x%01y", NameB64: b64("x\x01y"),
		Path: "/x%01y", PathB64: b64("/x\x01y"), Reason: "missing"}
	dup := packmanifest.SkippedRecord{Type: "skipped", Key: "z", Path: "/z", Reason: "duplicate"}
	base := &packmanifest.Manifest{Members: []packmanifest.MemberRecord{literal},
		Skipped: []packmanifest.SkippedRecord{encoded, dup}}

	ch := &Chain{Runs: []Run{{"p/", base}}}
	got := ch.Holes()
	if len(got) != 1 || got[0].Name() != "x\x01y" || got[0].SourcePath() != "/x\x01y" {
		t.Fatalf("holes %+v, want the encoded name alone", got)
	}

	filled := packmanifest.MemberRecord{Type: "member", Key: "x%01y~s3up1", NameB64: b64("x\x01y")}
	ch.Runs = append(ch.Runs, Run{"p.patch-1/", &packmanifest.Manifest{Members: []packmanifest.MemberRecord{filled}}})
	if h := ch.Holes(); len(h) != 0 {
		t.Errorf("holes after the patch: %+v", h)
	}
	if m, _ := ch.Member("x%01y"); m == nil || m.Name() != "x%01y" {
		t.Errorf("by key: %+v, want the literal name", m)
	}
	if m, _ := ch.MemberNamed("x\x01y"); m == nil || m.Key != "x%01y~s3up1" {
		t.Errorf("by name: %+v, want the patch's member", m)
	}
	if k := ch.Keys(); k["x%01y"] != "x%01y" || k["x%01y~s3up1"] != "x\x01y" {
		t.Errorf("keys %q", k)
	}
}
