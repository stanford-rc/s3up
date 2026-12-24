package main

// Planning a restore of many files: -extract -o DIR without one -member.
//
// The plan is made in full before anything is written: which runs make up
// the archive, which of their members are wanted, where each one goes under
// the destination, and what is there already.  See restore.go for carrying
// it out.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/nullist"
	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// restoring reports whether extract is to restore many files under a
// directory, rather than one member or a check.
func (o *Options) restoring() bool {
	return o.Extract && !o.VerifyOnly && (o.Member == "" || o.Member == "-")
}

// An archive is the members of one or more runs, each run with its patches,
// by name.
type archive struct {
	members map[string]*packmanifest.MemberRecord

	// clashes are the names that unrelated runs hold different copies
	// of, with the prefixes of two of those runs.
	clashes map[string][2]string

	// skipped are the inputs the runs skipped, by name, the newest
	// record of each.
	skipped map[string]*packmanifest.SkippedRecord

	// broken says why the copy of a member that a baseline points to
	// cannot be used, by name.  The member is in members as well.
	broken map[string]string

	// deleted says where the last copy is of an object the source no
	// longer has, by name, and lateSkips are the objects the newest run
	// of a chain skipped, of which members may hold an older copy.
	deleted   map[string]string
	lateSkips map[string]*packmanifest.SkippedRecord

	// notes say how the archive falls short of the source it is a copy
	// of.  None is a failure.
	notes []string

	// problems counts the runs and patches that could not be used, each
	// already logged.
	problems int
}

// loadArchive reads the run at -run-prefix and its patches or, when there
// is no manifest there, every run beneath it.  A run made with -since is
// taken as -restore says, and refused without it.
func loadArchive(ctx context.Context, opts *Options) (*archive, error) {
	a := &archive{
		members:   map[string]*packmanifest.MemberRecord{},
		clashes:   map[string][2]string{},
		skipped:   map[string]*packmanifest.SkippedRecord{},
		broken:    map[string]string{},
		deleted:   map[string]string{},
		lateSkips: map[string]*packmanifest.SkippedRecord{},
	}

	found, err := loadRuns(ctx, opts, opts.RunPrefix, "")
	if err != nil {
		return nil, err
	}
	if found.exact {
		return a, a.addAll(ctx, opts, found.chains)
	}
	for _, p := range found.incomplete {
		log.Printf("run %s/%s has no manifest, so it did not finish; its files are not restored", opts.bucket, p)
		a.problems++
	}
	if len(found.prefixes) == 0 {
		if len(found.incomplete) > 0 {
			return nil, errors.New("there is no complete run to restore from")
		}
		return nil, fmt.Errorf("there is no run at or beneath %s/%s", opts.bucket, opts.RunPrefix)
	}

	var usable []*packrun.Chain
	for i, ch := range found.chains {
		switch p := found.prefixes[i]; {
		case ch == nil:
			log.Printf("run %s/%s cannot be read, so its files are not restored: %s", opts.bucket, p, found.errs[i])
			a.problems++
		case ch.Runs[0].Manifest.Run.Patches != "":
			log.Printf("%s/%s is a patch of %s, which has no manifest; its files are not restored "+
				"unless it is given as -run-prefix", opts.bucket, p, ch.Runs[0].Manifest.Run.Patches)
			a.problems++
		default:
			usable = append(usable, ch)
		}
	}
	return a, a.addAll(ctx, opts, usable)
}

// foundRuns are the runs at or beneath a prefix.
type foundRuns struct {
	exact bool // the prefix is itself a run, the only one here

	// the runs with a manifest, each with its patches, or nil and why it
	// could not be read
	prefixes []string
	chains   []*packrun.Chain
	errs     []error

	incomplete []string // the runs with volumes but no manifest
}

// loadRuns reads the run at prefix and its patches or, when there is no
// manifest there, every run beneath it but the one at except.
func loadRuns(ctx context.Context, opts *Options, prefix, except string) (*foundRuns, error) {
	load := func(prefix string) (*packrun.Chain, error) {
		c := opts.s3.Get()
		defer opts.s3.Put(c)
		return packrun.LoadChain(ctx, c, opts.bucket, prefix)
	}

	ch, err := load(prefix)
	if err == nil {
		return &foundRuns{exact: true, prefixes: []string{prefix}, chains: []*packrun.Chain{ch}, errs: []error{nil}}, nil
	}
	if s3src.StatusOf(err) != http.StatusNotFound {
		return nil, err
	}

	f := &foundRuns{}
	if f.prefixes, f.incomplete, err = findRuns(ctx, opts, prefix, except); err != nil {
		return nil, err
	}
	f.chains = make([]*packrun.Chain, len(f.prefixes))
	f.errs = make([]error, len(f.prefixes))
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, p := range f.prefixes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			f.chains[i], f.errs[i] = load(p)
		}()
	}
	wg.Wait()
	return f, ctx.Err()
}

// addAll puts what the runs hold in the archive, as -restore says.
func (a *archive) addAll(ctx context.Context, opts *Options, chains []*packrun.Chain) error {
	from := map[string]string{}
	if opts.Restore == restoreRun {
		for _, ch := range chains {
			a.add(ch, from)
		}
		return nil
	}

	var runs []packrun.Run
	have := map[string]*packmanifest.Manifest{}
	byPrefix := map[string]*packrun.Chain{}
	for _, ch := range chains {
		r := ch.Runs[0]
		if r.Manifest.Run.Since != "" && opts.Restore == "" {
			return needChoice(opts, r)
		}
		runs = append(runs, r)
		have[r.Prefix], byPrefix[r.Prefix] = r.Manifest, ch
	}
	newest, err := newestRuns(runs, opts.RunPrefix)
	if err != nil {
		return err
	}
	for _, r := range newest {
		run := &r.Manifest.Run
		if run.Since != "" {
			if err := a.addSource(ctx, opts, byPrefix[r.Prefix], have, from); err != nil {
				return err
			}
			continue
		}
		// with no earlier run, what it packed is all there is
		a.add(byPrefix[r.Prefix], from)
		if run.Deferred > 0 {
			a.notes = append(a.notes, fmt.Sprintf("run %s left %d objects (%s) for a later run, so it does not hold them",
				r.Prefix, run.Deferred, bytesize.Size(run.DeferredBytes)))
		}
	}
	return nil
}

// add puts a chain's members in the archive: within the chain, the newest
// run's copy of a name, and the last one in that run.  from holds the run
// each name came from, across the calls that build one archive.
func (a *archive) add(ch *packrun.Chain, from map[string]string) {
	base := ch.Runs[0].Prefix
	a.checkPatches(ch)

	newest := map[string]*packmanifest.MemberRecord{}
	for _, r := range ch.Runs {
		for i := range r.Manifest.Members {
			m := &r.Manifest.Members[i]
			newest[m.Name()] = m
		}
		for i := range r.Manifest.Skipped {
			s := &r.Manifest.Skipped[i]
			if s.Reason != packmanifest.SkipDuplicate {
				a.skipped[s.Name()] = s
			}
		}
	}
	a.merge(newest, base, from)
}

// checkPatches logs, and counts as problems, the patches of ch that finished
// but could not be used.
func (a *archive) checkPatches(ch *packrun.Chain) {
	for _, msg := range ch.Ignored {
		log.Print(msg)
	}
	a.problems += ch.Unused
	if ch.ListErr != nil {
		log.Printf("unable to list the patches of %s/%s, so what they hold is not restored: %s",
			ch.Bucket, ch.Runs[0].Prefix, ch.ListErr)
		a.problems++
	}
}

// merge adds members that belong to the run at base.
func (a *archive) merge(members map[string]*packmanifest.MemberRecord, base string, from map[string]string) {
	for name, m := range members {
		if have := a.members[name]; have != nil && !sameMember(have, m) {
			a.clashes[name] = [2]string{from[name], base}
			continue
		}
		a.members[name] = m
		from[name] = base
	}
}

// sameMember reports whether restoring either record gives the same thing.
func sameMember(a, b *packmanifest.MemberRecord) bool {
	return a.Kind == b.Kind && a.Size == b.Size && a.SHA256 == b.SHA256 &&
		a.MTime == b.MTime && a.LinkTarget() == b.LinkTarget()
}

// notPacked counts the skipped inputs that no run holds.
func (a *archive) notPacked() int {
	n := 0
	for name := range a.skipped {
		if a.members[name] == nil {
			n++
		}
	}
	return n
}

// findRuns lists the runs beneath prefix, but for the one at except: those
// with a manifest, and those with volumes but none.  A patch of a run in the first list is in
// neither, since loading that run finds it.
func findRuns(ctx context.Context, opts *Options, prefix, except string) (complete, incomplete []string, err error) {
	hasManifest := map[string]bool{}
	l := &s3src.Lister{Pool: opts.s3, Bucket: opts.bucket, Prefix: prefix}
	err = l.Each(ctx, func(o s3src.Object) error {
		dir, base := path.Split(o.Key)
		if dir == except {
			return nil
		}
		if base == packmanifest.FileName {
			hasManifest[dir] = true
		} else if volumeNameRe.MatchString(base) {
			hasManifest[dir] = hasManifest[dir]
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	for p, ok := range hasManifest {
		if base, isPatch := packrun.PatchBase(p); isPatch && hasManifest[base] {
			continue
		}
		if ok {
			complete = append(complete, p)
		} else {
			incomplete = append(incomplete, p)
		}
	}
	sort.Strings(complete)
	sort.Strings(incomplete)
	return complete, incomplete, nil
}

// What a restore does with one member.
type restoreAction int

const (
	restoreIt  restoreAction = iota
	restoreNot               // what is there already is the same
	restoreBad               // it cannot be restored; see reason
)

// A restoreItem is one member to restore.
type restoreItem struct {
	m    *packmanifest.MemberRecord
	name string

	// rel is where it goes, slash-separated and relative to the
	// destination, and path the same as a local path.
	rel  string
	path string

	action restoreAction
	reason string

	// was is what is at path, nil if nothing is.
	was fs.FileInfo
}

// stripName returns the member name -strip gives, without a final slash:
// a local path as pack would name it, or for an s3:// URL its bucket and
// key.
func stripName(strip string) (string, error) {
	if strip == "" {
		return "", nil
	}
	if strings.HasPrefix(strip, "s3://") {
		loc, err := s3src.ParseURL(strip)
		if err != nil {
			return "", err
		}
		if loc.Key == "" {
			return loc.Bucket, nil
		}
		return loc.Bucket + "/" + strings.TrimSuffix(loc.Key, "/"), nil
	}
	return memberName(strip)
}

// afterStrip returns what is left of name once strip, a whole number of its
// leading components, is removed.  ok is false if name is not strip or
// something beneath it.
func afterStrip(name, strip string) (rel string, ok bool) {
	if strip == "" {
		return name, true
	}
	if name == strip {
		return "", true
	}
	return strings.CutPrefix(name, strip+"/")
}

// readMemberList reads the NUL-separated list "-member -" takes.
func readMemberList(r io.Reader) ([]string, error) {
	var out []string
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	sc.Split(nullist.Split())
	for sc.Scan() {
		if s := sc.Text(); s != "" {
			out = append(out, s)
		}
	}
	if err := sc.Err(); errors.Is(err, nullist.ErrNoNUL) {
		return nil, fmt.Errorf("reading the list of members: %w: %s", err, nullist.PathHint)
	} else if err != nil {
		return nil, fmt.Errorf("reading the list of members: %w", err)
	}
	if len(out) == 0 {
		return nil, errors.New("the list of members on standard input is empty")
	}
	return out, nil
}

// A missingMember is a listed member the archive does not hold.
type missingMember struct {
	label  string
	reason string
}

// choose returns the members to restore, sorted by name, each with rel set
// to what is left of its name after -strip.  list is what -member - read,
// or nil to select with the patterns.
func (a *archive) choose(opts *Options, list []string) ([]*restoreItem, []missingMember, error) {
	strip, err := stripName(opts.Strip)
	if err != nil {
		return nil, nil, fmt.Errorf("-strip: %w", err)
	}

	var names []string
	var missing []missingMember
	if list != nil {
		names, missing = a.find(list)
	} else {
		f := opts.srcFilter
		for name := range a.members {
			if f != nil {
				// include patterns see only what is under -strip, so
				// that they can pick it out of a larger archive
				rel, ok := afterStrip(name, strip)
				if !ok {
					if f.HasIncludes() {
						continue
					}
					rel = name
				}
				if !f.MatchKey(rel) {
					continue
				}
			}
			names = append(names, name)
		}
		if len(names) == 0 {
			if len(a.members) == 0 {
				return nil, nil, errors.New("the archive holds no files")
			}
			return nil, nil, errors.New("nothing in the archive matches -include and -exclude")
		}
	}
	sort.Strings(names)

	var items []*restoreItem
	var outside, clash []string
	for _, name := range names {
		m := a.members[name]
		rel, ok := afterStrip(name, strip)
		if !ok || (rel == "" && m.Kind != packmanifest.KindDir) {
			outside = append(outside, m.Key)
			continue
		}
		if rel == "" {
			// the stripped directory is the destination, which is
			// left as it is
			continue
		}
		if _, ok := a.clashes[name]; ok {
			clash = append(clash, name)
			continue
		}
		it := &restoreItem{m: m, name: name, rel: rel}
		if why := a.broken[name]; why != "" {
			it.action, it.reason = restoreBad, why
		}
		items = append(items, it)
	}
	if len(outside) > 0 {
		return nil, nil, fmt.Errorf("%d of the files to restore are not under -strip %s, the first being %s; "+
			"to restore only what is under it, add -include '/**'", len(outside), opts.Strip, outside[0])
	}
	if len(clash) > 0 {
		c := a.clashes[clash[0]]
		return nil, nil, fmt.Errorf("%d of the files to restore are held by more than one run with different "+
			"contents or times, the first being %s, in %s and %s; give one run as -run-prefix",
			len(clash), a.members[clash[0]].Key, c[0], c[1])
	}
	return items, missing, nil
}

// find looks up each listed member as -member does: by key, name, s3://
// URL, then local path.
func (a *archive) find(list []string) (names []string, missing []missingMember) {
	byKey := make(map[string]string, len(a.members))
	for name, m := range a.members {
		byKey[m.Key] = name
	}
	seen := map[string]bool{}
	for _, want := range list {
		tries := []string{byKey[want], want}
		if loc, err := s3src.ParseURL(want); err == nil && loc.Key != "" {
			tries = append(tries, loc.Bucket+"/"+loc.Key)
		}
		if n, err := memberName(want); err == nil {
			tries = append(tries, n)
		}

		found := false
		reason := "not in the archive"
		for _, name := range tries {
			if name == "" {
				continue
			}
			if a.members[name] != nil {
				found = true
				if !seen[name] {
					seen[name] = true
					names = append(names, name)
				}
				break
			}
			if why := a.deleted[name]; why != "" {
				reason = "not in the archive: " + why
			}
			s := a.skipped[name]
			if s == nil {
				s = a.lateSkips[name]
			}
			if s != nil {
				reason = "not in the archive: skipped when it was packed (" + s.Reason
				if s.Detail != "" {
					reason += ": " + s.Detail
				}
				reason += ")"
			}
		}
		if found {
			continue
		}
		if strings.Contains(want, "\n") {
			reason += "; it holds a newline, and the list must be separated by NUL"
		}
		label, _ := memberLabel(want)
		missing = append(missing, missingMember{label, oneLine(reason)})
	}
	return names, missing
}

// oneLine keeps a reason to one field of one line of output.
func oneLine(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' || r == '\r' {
			return ' '
		}
		return r
	}, s)
}

// place decides where each item goes under dest.  A name that is safe and
// clashes with no other is its own path.  Any other, which only an object
// key can be, is adjusted as pack adjusts names inside a volume: "..", "."
// and empty components are replaced, components too long for a file system
// are shortened, and when one item is a file and another needs a directory
// of the same name, the later is renamed.  Items are in name order, so one
// selection always lands in the same places.
func place(items []*restoreItem, dest string) {
	namer := newTarNamer()
	for _, it := range items {
		var n string
		if it.m.Kind == packmanifest.KindDir {
			n = strings.TrimSuffix(namer.Dir(it.rel), "/")
		} else {
			n = namer.Name(it.rel)
		}
		it.rel = strings.TrimPrefix(n, tarNamePrefix)
		local := filepath.FromSlash(it.rel)
		if !filepath.IsLocal(local) {
			it.action, it.reason = restoreBad, "its name cannot be used as a path on this system"
		}
		it.path = filepath.Join(dest, local)
	}
}

// A dirState is what is at a directory's path under the destination.
type dirState struct {
	exists bool
	mode   fs.FileMode
	bad    string // why nothing can be put there
}

// survey finds what is already at each item's path, sets its action, and
// returns the state of every directory the items need.  No symbolic link
// under the destination is followed, so nothing there can send a file
// elsewhere.
func survey(ctx context.Context, items []*restoreItem, dest string, overwrite bool) (map[string]dirState, error) {
	dirs := map[string]dirState{"": {exists: true, mode: 0o700}}
	var look func(rel string) dirState
	look = func(rel string) dirState {
		if d, ok := dirs[rel]; ok {
			return d
		}
		d := look(parentOf(rel))
		if d.bad == "" && d.exists {
			d = dirState{}
			p := filepath.Join(dest, filepath.FromSlash(rel))
			fi, err := os.Lstat(p)
			switch {
			case errors.Is(err, fs.ErrNotExist):
			case err != nil:
				d.bad = err.Error()
			case fi.IsDir():
				d.exists, d.mode = true, fi.Mode()
			case fi.Mode()&fs.ModeSymlink != 0:
				d.bad = p + " is a symbolic link, which a restore does not follow"
			default:
				d.bad = p + " is not a directory"
			}
		}
		dirs[rel] = d
		return d
	}

	// only an item whose directory exists can have anything at its path,
	// so a restore into an empty directory looks up nothing here
	var check []*restoreItem
	for _, it := range items {
		if it.action == restoreBad {
			continue
		}
		if d := look(parentOf(it.rel)); d.bad != "" {
			it.action, it.reason = restoreBad, d.bad
		} else if d.exists {
			check = append(check, it)
		}
	}

	next := make(chan *restoreItem)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range next {
				if ctx.Err() == nil {
					it.compare(overwrite)
				}
			}
		}()
	}
	for _, it := range check {
		next <- it
	}
	close(next)
	wg.Wait()

	for _, it := range items {
		if it.m.Kind == packmanifest.KindDir && it.action != restoreBad {
			look(it.rel)
		}
	}
	return dirs, ctx.Err()
}

// parentOf returns the directory rel is in, "" at the top.
func parentOf(rel string) string {
	if i := strings.LastIndexByte(rel, '/'); i >= 0 {
		return rel[:i]
	}
	return ""
}

// compare sets the item's action from what is at its path.
func (it *restoreItem) compare(overwrite bool) {
	fi, err := os.Lstat(it.path)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	bad := func(reason string) { it.action, it.reason = restoreBad, reason }
	if err != nil {
		bad(err.Error())
		return
	}
	it.was = fi
	isLink := fi.Mode()&fs.ModeSymlink != 0

	switch it.m.Kind {
	case packmanifest.KindDir:
		if fi.IsDir() {
			it.action = restoreNot
		} else {
			bad("it is a directory, and something else is at " + it.path)
		}
		return
	case packmanifest.KindSymlink:
		if isLink {
			if target, err := os.Readlink(it.path); err == nil && target == it.m.LinkTarget() {
				it.action = restoreNot
				return
			}
		}
	default:
		mtime, err := time.Parse(time.RFC3339Nano, it.m.MTime)
		if err == nil && fi.Mode().IsRegular() && fi.Size() == it.m.Size && fi.ModTime().Unix() == mtime.Unix() {
			it.action = restoreNot
			return
		}
	}

	switch {
	case !fi.Mode().IsRegular() && !isLink:
		bad(it.path + " is not a file or symbolic link, so it is not replaced")
	case !overwrite:
		bad(it.path + " exists and differs; -overwrite would replace it")
	}
}
