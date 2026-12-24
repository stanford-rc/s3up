package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// verifyRunFixture packs sampleFiles, which spans several volumes, and
// returns the run prefix and its manifest.
func verifyRunFixture(t *testing.T, e *testS3) (string, *packmanifest.Manifest) {
	t.Helper()
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Volumes) < 3 {
		t.Fatalf("fixture has %d volumes, want at least 3", len(m.Volumes))
	}
	return prefix, m
}

func verifyRunArgs(e *testS3, prefix string, extra ...string) []string {
	return append([]string{"-bucket", e.Bucket, "-extract", "-run-prefix", prefix,
		"-verify-only"}, extra...)
}

// resultLines parses verify-run standard output into key -> line.
func resultLines(t *testing.T, stdout string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, l := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		f := strings.SplitN(l, "\t", 3)
		if len(f) < 2 || (f[0] != "ok" && f[0] != "FAIL") {
			t.Fatalf("malformed result line %q", l)
		}
		out[f[1]] = l
	}
	return out
}

// Every member is reported ok, the manifest is fetched once, and each volume
// is read with exactly one whole-object GET.
func TestVerifyRun(t *testing.T) {
	for _, conc := range []string{"1", "3"} {
		t.Run("concurrent-objects="+conc, func(t *testing.T) {
			e := newTestS3(t)
			prefix, m := verifyRunFixture(t, e)

			var before int
			if f := e.Fake; f != nil {
				before = len(f.Calls(s3fake.OpGetObject))
			}

			r := runCLI(t, e, nil, verifyRunArgs(e, prefix, "-concurrent-objects", conc)...)
			if r.Code != exitOK {
				t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
			}

			lines := strings.Split(strings.TrimSuffix(r.Stdout, "\n"), "\n")
			if len(lines) != len(m.Members) {
				t.Fatalf("%d result lines, want %d", len(lines), len(m.Members))
			}
			// volume order, then offset order, whatever the concurrency
			for i, mr := range m.Members {
				if want := "ok\t" + mr.Key; lines[i] != want {
					t.Errorf("line %d = %q, want %q", i, lines[i], want)
				}
			}
			if want := fmt.Sprintf("verified %d members in %d volumes", len(m.Members), len(m.Volumes)); !strings.Contains(r.Stderr, want) {
				t.Errorf("stderr lacks %q:\n%s", want, r.Stderr)
			}

			f := e.Fake
			if f == nil {
				return
			}
			gets := f.Calls(s3fake.OpGetObject)[before:]
			perKey := map[string]int{}
			for _, c := range gets {
				perKey[c.Key]++
				if c.Range != "" {
					t.Errorf("GET %s sent Range %q; a volume should be read whole", c.Key, c.Range)
				}
			}
			if n := perKey[prefix+packmanifest.FileName]; n != 1 {
				t.Errorf("manifest fetched %d times, want 1", n)
			}
			for _, v := range m.Volumes {
				if perKey[v.Key] != 1 {
					t.Errorf("volume %s fetched %d times, want 1", v.Key, perKey[v.Key])
				}
			}
			if len(gets) != 1+len(m.Volumes) {
				t.Errorf("%d GETs, want %d", len(gets), 1+len(m.Volumes))
			}
		})
	}
}

// A corrupt member fails, its neighbours still verify, and the volume as a
// whole is reported as faulty.
func TestVerifyRunDetectsCorruptMember(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)

	var bad packmanifest.MemberRecord
	for _, mr := range m.Members {
		if mr.Size > 1000 {
			bad = mr
			break
		}
	}
	body := e.Get(t, bad.Volume)
	body[bad.Offset+bad.Size/2] ^= 0xff
	f.PutRaw(e.Bucket, bad.Volume, body)

	r := runCLI(t, e, nil, verifyRunArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	res := resultLines(t, r.Stdout)
	if len(res) != len(m.Members) {
		t.Errorf("%d results, want %d", len(res), len(m.Members))
	}
	for _, mr := range m.Members {
		got := res[mr.Key]
		if mr.Key == bad.Key {
			if !strings.HasPrefix(got, "FAIL\t") || !strings.Contains(got, "does not match") {
				t.Errorf("corrupt member reported %q", got)
			}
		} else if got != "ok\t"+mr.Key {
			t.Errorf("intact member reported %q", got)
		}
	}
	if !strings.Contains(r.Stderr, "1 of "+fmt.Sprint(len(m.Members))+" members failed") {
		t.Errorf("summary does not count the failure:\n%s", r.Stderr)
	}
}

// Damage outside every member's data, here in a tar header, leaves each
// member intact but fails the volume's own SHA-256, and so the run.
func TestVerifyRunDetectsCorruptHeader(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)

	mr := m.Members[len(m.Members)-1]
	body := e.Get(t, mr.Volume)
	body[mr.Offset-1] ^= 0xff // the last byte of the member's header block
	f.PutRaw(e.Bucket, mr.Volume, body)

	r := runCLI(t, e, nil, verifyRunArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	for k, l := range resultLines(t, r.Stdout) {
		if l != "ok\t"+k {
			t.Errorf("member reported %q, want ok", l)
		}
	}
	if !strings.Contains(r.Stderr, mr.Volume+": sha256") {
		t.Errorf("stderr does not report the volume checksum:\n%s", r.Stderr)
	}
}

// A body that breaks partway is resumed from the byte reached, pinned to the
// same object, and the run still verifies.
func TestVerifyRunResumesABrokenRead(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)
	vol := m.Volumes[0].Key

	const cut = 100000
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Key == vol && r.Attempt == 1 {
			return &s3fake.FaultAction{TruncateBody: cut}
		}
		return nil
	})

	r := runCLI(t, e, nil, verifyRunArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	var ranges []string
	for _, c := range f.Calls(s3fake.OpGetObject) {
		if c.Key == vol {
			ranges = append(ranges, c.Range)
		}
	}
	if want := []string{"", fmt.Sprintf("bytes=%d-", cut)}; fmt.Sprint(ranges) != fmt.Sprint(want) {
		t.Errorf("GETs of %s had ranges %q, want %q", vol, ranges, want)
	}
	if !strings.Contains(r.Stderr, "resuming") {
		t.Errorf("stderr does not mention the resume:\n%s", r.Stderr)
	}
}

// A read that keeps breaking gives up after -max-attempts GETs and fails
// the members it could not reach.
func TestVerifyRunGivesUp(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)
	vol := m.Volumes[0].Key

	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Key == vol {
			return &s3fake.FaultAction{TruncateBody: 1}
		}
		return nil
	})

	r := runCLI(t, e, nil, verifyRunArgs(e, prefix, "-max-attempts", "2")...)
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	var n int
	for _, c := range f.Calls(s3fake.OpGetObject) {
		if c.Key == vol {
			n++
		}
	}
	if n != 2 {
		t.Errorf("%d GETs of %s, want 2", n, vol)
	}
	res := resultLines(t, r.Stdout)
	for _, mr := range m.Members {
		got := res[mr.Key]
		if mr.Volume == vol && mr.Size > 0 && !strings.HasPrefix(got, "FAIL\t") {
			t.Errorf("unreachable member reported %q", got)
		}
		if mr.Volume != vol && got != "ok\t"+mr.Key {
			t.Errorf("member of another volume reported %q", got)
		}
	}
}

// If the object is replaced between the broken read and the resume, the
// resume must be refused rather than splice two objects together.
func TestVerifyRunRefusesToSpliceAReplacedObject(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)
	vol := m.Volumes[0].Key

	orig := e.Get(t, vol)
	replaced := append([]byte(nil), orig...)
	// identical up to and past the cut, different only later, so a splice
	// would go unnoticed by a check of the first bytes alone
	replaced[len(replaced)-1] ^= 0xff

	// count GETs here: the fake's Attempt already includes e.Get above
	var gets int
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op != s3fake.OpGetObject || r.Key != vol {
			return nil
		}
		gets++
		switch gets {
		case 1:
			return &s3fake.FaultAction{TruncateBody: 1000}
		case 2:
			f.PutRaw(e.Bucket, vol, replaced)
		}
		return nil
	})

	r := runCLI(t, e, nil, verifyRunArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "PreconditionFailed") && !strings.Contains(r.Stderr, "412") {
		t.Errorf("stderr does not show the resume being refused:\n%s", r.Stderr)
	}
}
