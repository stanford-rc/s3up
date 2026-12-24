package main

// Restoring from a run made with -since.
//
// Such a run packs only what is new or changed, and its baseline says which
// run holds the copy of everything else, so the source as of the run is
// rebuilt from the baseline and the manifests of the runs it names.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// Values of -restore.
const (
	restoreSource = "source" // the whole source as of the run
	restoreRun    = "run"    // only what the run packed
)

// newestRuns picks the runs whose baselines give the latest state of each
// source: those that no other run continues from.  Runs of one source that
// form no single chain have no newest run, and are refused.  above is the
// prefix the runs were found at or beneath.
func newestRuns(runs []packrun.Run, above string) ([]packrun.Run, error) {
	continued := map[string]bool{}
	for _, r := range runs {
		for _, s := range startedFrom(&r.Manifest.Run) {
			continued[s] = true
		}
	}
	var out []packrun.Run
	bySource := map[string][]packrun.Run{}
	for _, r := range runs {
		if continued[r.Prefix] {
			continue
		}
		out = append(out, r)
		if src := r.Manifest.Run.Source; src != "" {
			bySource[src] = append(bySource[src], r)
		}
	}
	for src, ends := range bySource {
		since := false
		var names []string
		for _, r := range ends {
			since = since || r.Manifest.Run.Since != ""
			names = append(names, r.Prefix)
		}
		if len(ends) > 1 && since {
			sort.Strings(names)
			return nil, fmt.Errorf("the runs of %s do not form a single chain, so none is the newest: "+
				"give one of these as -run-prefix: %s", src, strings.Join(names, ", "))
		}
	}
	if err := checkLocalChains(runs, out, above); err != nil {
		return nil, err
	}
	return out, nil
}

// startedFrom lists the runs that run continues from.
func startedFrom(run *packmanifest.RunRecord) []string {
	switch {
	case len(run.SinceRuns) > 0:
		return run.SinceRuns
	case run.Since != "":
		return []string{run.Since}
	}
	return nil
}

// checkLocalChains refuses runs of local files whose newest is in doubt.
// Such runs do not say what tree they are of, and a prefix may well hold
// chains of several, so ends counts as one source's only when two of them
// continue from one run, or when a run that should be beneath above, and so
// would tie an end to the others, is not there.
func checkLocalChains(runs, ends []packrun.Run, above string) error {
	byPrefix := map[string]packrun.Run{}
	for _, r := range runs {
		byPrefix[r.Prefix] = r
	}
	var local []string
	for _, r := range ends {
		if r.Manifest.Run.Source == "" {
			local = append(local, r.Prefix)
		}
	}
	sort.Strings(local)

	endOf := map[string]string{} // run -> the end that continues from it
	for _, end := range local {
		todo := startedFrom(&byPrefix[end].Manifest.Run)
		for len(todo) > 0 {
			p := todo[0]
			todo = todo[1:]
			switch other, seen := endOf[p]; {
			case seen && other != end:
				return fmt.Errorf("runs %s and %s both continue from %s, so neither is the newest: "+
					"give one of them as the prefix", other, end, p)
			case seen:
				continue
			}
			endOf[p] = end
			r, ok := byPrefix[p]
			if !ok {
				if len(local) > 1 && strings.HasPrefix(p, above) {
					return fmt.Errorf("run %s continues from %s, which is missing, so it is not known which "+
						"of the other runs it replaces: give one of these as the prefix: %s",
						end, p, strings.Join(local, ", "))
				}
				continue
			}
			todo = append(todo, startedFrom(&r.Manifest.Run)...)
		}
	}
	return nil
}

// needChoice is the refusal of a run made with -since when -restore was not
// given.
func needChoice(opts *Options, r packrun.Run) error {
	if r.Prefix == opts.RunPrefix {
		return fmt.Errorf("it was made with -since, so it holds only what changed since %s: add -restore source "+
			"for the whole source as of this run, or -restore run for only what this run packed", r.Manifest.Run.Since)
	}
	return fmt.Errorf("%s was made with -since, so it holds only what changed since %s: add -restore source "+
		"for the whole source as of the newest run, or -restore run for what each run packed",
		r.Prefix, r.Manifest.Run.Since)
}

// fetchManifests fetches the manifests of runs, several at a time.
func fetchManifests(ctx context.Context, opts *Options, prefixes []string) ([]*packmanifest.Manifest, []error) {
	ms := make([]*packmanifest.Manifest, len(prefixes))
	errs := make([]error, len(prefixes))
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, p := range prefixes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			ms[i], _, errs[i] = fetchRunManifest(ctx, opts, p)
		}()
	}
	wg.Wait()
	return ms, errs
}

// addSource puts the whole source as of the first run of ch in the archive,
// with what that run's patches filled in.  have holds the manifests already
// read, by prefix.  A copy the archive should have
// but does not is kept as a broken member, so that it is reported if it is
// wanted.
func (a *archive) addSource(ctx context.Context, opts *Options, ch *packrun.Chain,
	have map[string]*packmanifest.Manifest, from map[string]string) error {

	r := ch.Runs[0]
	run := &r.Manifest.Run
	source, things := run.Source, "objects"
	if source == "" {
		source, things = "local files", "files"
		a.checkPatches(ch) // a run read from S3 has none
	}
	if run.BaselineSHA256 == "" {
		return fmt.Errorf("%s has no baseline, so what it did not pack is not known", r.Prefix)
	}
	log.Printf("restoring %s as of run %s, completed %s", source, r.Prefix, run.Completed)

	byRun := map[string][]*packmanifest.BaselineRecord{}
	b, err := openBaseline(ctx, opts, r.Prefix, packmanifest.BaselineName, run.BaselineSHA256)
	if err != nil {
		return err
	}
	defer b.Close()
	for {
		rec, err := b.Next()
		if err != nil {
			return err
		}
		if rec == nil {
			break
		}
		byRun[rec.Run] = append(byRun[rec.Run], rec)
	}

	var fetch []string
	for p := range byRun {
		if have[p] == nil {
			fetch = append(fetch, p)
		}
	}
	sort.Strings(fetch)
	ms, errs := fetchManifests(ctx, opts, fetch)
	if err := ctx.Err(); err != nil {
		return err
	}
	unread := map[string]bool{}
	for i, p := range fetch {
		if errs[i] != nil {
			log.Printf("run %s/%s, which holds %d of the files, cannot be read: %s",
				opts.bucket, p, len(byRun[p]), errs[i])
			unread[p] = true
			continue
		}
		have[p] = ms[i]
	}

	members := map[string]*packmanifest.MemberRecord{}
	patched := map[string]bool{}
	for p, recs := range byRun {
		var byKey map[string]*packmanifest.MemberRecord
		if !unread[p] {
			byKey = make(map[string]*packmanifest.MemberRecord, len(have[p].Members))
			for i := range have[p].Members {
				byKey[have[p].Members[i].Key] = &have[p].Members[i]
			}
		}
		for _, rec := range recs {
			m := byKey[rec.Key]
			var err error
			if unread[p] {
				err = fmt.Errorf("its copy is in run %s, which cannot be read", p)
			} else {
				err = checkCopy(rec, m)
			}
			if err != nil {
				m = &packmanifest.MemberRecord{Key: rec.Key, NameB64: rec.NameB64, Size: rec.Size, MTime: rec.MTime,
					Kind: rec.Kind, Target: rec.Target, TargetB64: rec.TargetB64}
				a.broken[rec.Name()] = err.Error()
			}
			members[rec.Name()] = asOf(rec, m)
		}
	}
	for _, p := range ch.Runs[1:] {
		for i := range p.Manifest.Members {
			m := &p.Manifest.Members[i]
			members[m.Name()] = m
			delete(a.broken, m.Name())
			patched[m.Name()] = true
		}
	}
	a.merge(members, r.Prefix, from)

	stale := 0
	for i := range r.Manifest.Skipped {
		s := &r.Manifest.Skipped[i]
		switch s.Reason {
		case packmanifest.SkipDuplicate, packmanifest.SkipNotRegular:
			continue
		}
		if patched[s.Name()] {
			continue
		}
		if run.Source == "" && s.Reason == packmanifest.SkipMissing && members[s.Name()] == nil {
			// the list named it, but it was gone, as the
			// baseline has it
			a.lateSkips[s.Name()] = s
			continue
		}
		stale++
		a.lateSkips[s.Name()] = s
	}
	const so = "so some restored files may be older versions and others missing"
	if run.Deferred > 0 {
		a.notes = append(a.notes, fmt.Sprintf("run %s left %d new or changed %s (%s) for a later run, %s",
			r.Prefix, run.Deferred, things, bytesize.Size(run.DeferredBytes), so))
	}
	if stale > 0 {
		a.notes = append(a.notes, fmt.Sprintf("run %s skipped %d new or changed %s, %s", r.Prefix, stale, things, so))
	}

	if opts.Member != "-" || run.Deleted == 0 {
		return nil
	}
	// only a list can ask for what is not there
	return eachDeleted(ctx, opts, r, func(rec *packmanifest.BaselineRecord) {
		a.deleted[rec.Name()] = deletedReason(r.Prefix, rec)
	})
}

// checkCopy checks that m, the member a baseline record points to, is the
// copy it describes.
func checkCopy(rec *packmanifest.BaselineRecord, m *packmanifest.MemberRecord) error {
	if m == nil {
		return fmt.Errorf("the baseline says run %s holds it, but that run's manifest does not", rec.Run)
	}
	etag := ""
	if m.SourceETag != nil {
		etag = *m.SourceETag
	}
	if m.Name() != rec.Name() || m.Size != rec.Size || m.MTime != rec.MTime || etag != rec.ETag ||
		m.Kind != rec.Kind || m.LinkTarget() != rec.LinkTarget() {
		return fmt.Errorf("its copy in run %s is not the one the baseline describes", rec.Run)
	}
	return nil
}

// asOf is m with the mode and owner the baseline record gives it, if any: a
// later run that found only those changed did not pack the file again.
func asOf(rec *packmanifest.BaselineRecord, m *packmanifest.MemberRecord) *packmanifest.MemberRecord {
	if rec.Mode == "" {
		return m
	}
	c := *m
	c.Mode, c.UID, c.GID, c.User, c.Group = rec.Mode, rec.UID, rec.GID, rec.User, rec.Group
	return &c
}

// eachDeleted calls fn with the last record of each object r found gone.
func eachDeleted(ctx context.Context, opts *Options, r packrun.Run, fn func(*packmanifest.BaselineRecord)) error {
	// a deletion is a baseline record with one more field
	d, err := openBaseline(ctx, opts, r.Prefix, packmanifest.DeletedName, r.Manifest.Run.DeletedSHA256)
	if err != nil {
		return err
	}
	defer d.Close()
	for {
		rec, err := d.Next()
		if err != nil || rec == nil {
			return err
		}
		fn(rec)
	}
}

func deletedReason(run string, rec *packmanifest.BaselineRecord) string {
	return fmt.Sprintf("run %s found it gone from the source; its last copy is in run %s", run, rec.Run)
}

// memberRank says how well a record matches what -member names: 0 not at
// all, and otherwise higher for the earlier of the ways findMember tries.
func memberRank(rec *packmanifest.BaselineRecord, want string) int {
	name := rec.Name()
	if rec.Key == want {
		return 4
	}
	if name == want {
		return 3
	}
	if loc, err := s3src.ParseURL(want); err == nil && loc.Key != "" && name == loc.Bucket+"/"+loc.Key {
		return 2
	}
	if n, err := memberName(want); err == nil && name == n {
		return 1
	}
	return 0
}

// errNotInBaseline means a baseline has no record of a member.
var errNotInBaseline = errors.New("not in the baseline")

// findInBaseline finds the member -member names through the baseline of r,
// a run made with -since that did not pack it.
func findInBaseline(ctx context.Context, opts *Options, r packrun.Run) (*packmanifest.MemberRecord, error) {
	run := &r.Manifest.Run
	if run.BaselineSHA256 == "" {
		return nil, errNotInBaseline
	}
	b, err := openBaseline(ctx, opts, r.Prefix, packmanifest.BaselineName, run.BaselineSHA256)
	if err != nil {
		return nil, err
	}
	defer b.Close()
	var found *packmanifest.BaselineRecord
	best := 0
	for {
		rec, err := b.Next()
		if err != nil {
			return nil, err
		}
		if rec == nil {
			break
		}
		if n := memberRank(rec, opts.Member); n > best {
			found, best = rec, n
		}
	}

	if found == nil {
		if run.Deleted == 0 {
			return nil, errNotInBaseline
		}
		var gone *packmanifest.BaselineRecord
		err := eachDeleted(ctx, opts, r, func(rec *packmanifest.BaselineRecord) {
			if n := memberRank(rec, opts.Member); n > best {
				gone, best = rec, n
			}
		})
		if err != nil {
			return nil, err
		}
		if gone == nil {
			return nil, errNotInBaseline
		}
		return nil, errors.New(deletedReason(r.Prefix, gone))
	}

	m, _, err := fetchRunManifest(ctx, opts, found.Run)
	if err != nil {
		return nil, fmt.Errorf("its copy is in run %s, which cannot be read: %w", found.Run, err)
	}
	var member *packmanifest.MemberRecord
	for i := range m.Members {
		if m.Members[i].Key == found.Key {
			member = &m.Members[i]
		}
	}
	if err := checkCopy(found, member); err != nil {
		return nil, err
	}

	msg := fmt.Sprintf("%s was not packed by run %s; using the copy in run %s", opts.Member, r.Prefix, found.Run)
	skipped := ""
	for i := range r.Manifest.Skipped {
		if s := &r.Manifest.Skipped[i]; s.Name() == found.Name() {
			skipped = s.Reason
		}
	}
	switch {
	case skipped != "":
		msg += fmt.Sprintf(", an older version: run %s skipped it (%s)", r.Prefix, skipped)
	case run.Deferred > 0:
		msg += fmt.Sprintf(", which may be an older version: run %s left %d new or changed objects for a later run",
			r.Prefix, run.Deferred)
	}
	log.Print(msg)
	return asOf(found, member), nil
}
