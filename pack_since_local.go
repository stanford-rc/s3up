package main

// Packing what changed among local files.
//
// A run of local files made with -since starts from an earlier run, or from
// every run beneath a prefix, and packs only the files that are new or
// changed since.  Unlike a -source listing, the list of paths need not name
// everything: a file an earlier run holds that the list does not name is
// looked for on disk, and is carried forward unless it is gone.  Like one,
// the run decides everything before it packs anything, and records in its
// baseline which run holds the copy of each file.
//
// A file has changed if its size or mtime has.  One whose mode or owner
// alone differs is not packed again: its record takes the new values and
// keeps pointing at the copy there is.  A directory or link costs only a
// header, and is packed again if anything about it differs.
//
// The state of every file, and the list, are held in memory: neither comes
// sorted, so they cannot be merged from disk as a listing is.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/nullist"
	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
)

// lookupConcurrency bounds the files looked up at once, and lookupBatch the
// listed paths read before they are.
const (
	lookupConcurrency = 16
	lookupBatch       = 4096
)

// localSince is what a run of local files with -since starts from, and what
// it decided.
type localSince struct {
	what string   // what it starts from, for messages
	runs []string // the runs, when -since is a prefix above them

	recs map[string]*packmanifest.BaselineRecord // by name
	gone map[string]bool                         // those no longer on disk

	pack      []candidate // new and changed, in the order listed
	packBytes int64
	remoded   int // carried with another mode or owner
}

// loadLocalSince reads what the runs at or beneath -since hold.  Anything
// that would leave the starting point incomplete is refused, since a file
// wrongly thought new costs only space, but one wrongly left out of the
// baseline would be missing from every later restore.
func loadLocalSince(ctx context.Context, opts *Options) (*localSince, error) {
	found, err := loadRuns(ctx, opts, opts.Since, opts.RunPrefix)
	if err != nil {
		return nil, err
	}
	if len(found.incomplete) > 0 {
		return nil, fmt.Errorf("%s did not finish: %s; finish or delete what is there, or name the runs to "+
			"start from more closely", plural(len(found.incomplete), "run"), firstFew(found.incomplete))
	}
	if len(found.chains) == 0 {
		return nil, fmt.Errorf("there is no run at or beneath %s/%s", opts.bucket, opts.Since)
	}

	var runs []packrun.Run
	byPrefix := map[string]*packrun.Chain{}
	for i, ch := range found.chains {
		p := found.prefixes[i]
		if ch == nil {
			return nil, fmt.Errorf("run %s/%s cannot be read: %w", opts.bucket, p, found.errs[i])
		}
		run := &ch.Runs[0].Manifest.Run
		switch {
		case run.Source != "":
			return nil, fmt.Errorf("%s/%s read from %s, not local files; a run follows only runs of the same kind",
				opts.bucket, p, describeSource(run.Source))
		case run.Patches != "":
			return nil, fmt.Errorf("%s/%s is a patch of %s; give that run, and its patches are counted with it",
				opts.bucket, p, run.Patches)
		case ch.ListErr != nil:
			return nil, fmt.Errorf("listing the patches of %s/%s: %w", opts.bucket, p, ch.ListErr)
		}
		for _, msg := range ch.Ignored {
			log.Print(msg)
		}
		if ch.Unused > 0 {
			return nil, fmt.Errorf("%s of %s/%s cannot be used, so what the run holds is not known",
				plural(ch.Unused, "patch run"), opts.bucket, p)
		}
		runs = append(runs, ch.Runs[0])
		byPrefix[p] = ch
	}
	newest, err := newestRuns(runs, opts.Since)
	if err != nil {
		return nil, err
	}

	s := &localSince{
		what: fmt.Sprintf("run %s/%s", opts.bucket, opts.Since),
		recs: map[string]*packmanifest.BaselineRecord{},
		gone: map[string]bool{},
	}
	if !found.exact {
		s.what = fmt.Sprintf("%s beneath %s/%s", plural(len(newest), "run"), opts.bucket, opts.Since)
	}
	from := map[string]string{} // name -> the run that gave it
	for _, r := range newest {
		if !found.exact {
			s.runs = append(s.runs, r.Prefix)
		}
		recs, err := runState(ctx, opts, byPrefix[r.Prefix])
		if err != nil {
			return nil, err
		}
		for name, rec := range recs {
			have := s.recs[name]
			// a directory is commonly in several shards or trees, and
			// is packed again if it is not as it was
			if have != nil && rec.Kind != packmanifest.KindDir && !sameCopy(have, rec) {
				return nil, fmt.Errorf("runs %s and %s hold different copies of %s, so it is not known which is "+
					"the newer; give one run", from[name], r.Prefix, rec.Key)
			}
			if have == nil {
				s.recs[name], from[name] = rec, r.Prefix
			}
		}
	}
	return s, nil
}

// sameCopy reports whether two records are of the same state of a file.
func sameCopy(a, b *packmanifest.BaselineRecord) bool {
	return a.Kind == b.Kind && a.Size == b.Size && a.MTime == b.MTime && a.LinkTarget() == b.LinkTarget()
}

// runState returns, by name, where the copy is of each file that existed as
// of the first run of ch, with what its patches filled in.
func runState(ctx context.Context, opts *Options, ch *packrun.Chain) (map[string]*packmanifest.BaselineRecord, error) {
	out := map[string]*packmanifest.BaselineRecord{}
	runs := ch.Runs
	if run := &runs[0].Manifest.Run; run.Since != "" {
		// the baseline has what the run packed as well
		if run.BaselineSHA256 == "" {
			return nil, fmt.Errorf("%s/%s has no baseline, so what it did not pack is not known", ch.Bucket, runs[0].Prefix)
		}
		b, err := openBaseline(ctx, opts, runs[0].Prefix, packmanifest.BaselineName, run.BaselineSHA256)
		if err != nil {
			return nil, err
		}
		defer b.Close()
		for {
			rec, err := b.Next()
			if err != nil {
				return nil, err
			}
			if rec == nil {
				break
			}
			out[rec.Name()] = rec
		}
		runs = runs[1:]
	}
	for _, r := range runs {
		for i := range r.Manifest.Members {
			m := &r.Manifest.Members[i]
			out[m.Name()] = baselineOf(r.Prefix, m)
		}
	}
	return out, nil
}

// compare reports whether the copy rec points to still serves for the file
// c describes, and whether the file's mode or owner is another than rec's.
func compare(rec *packmanifest.BaselineRecord, c *candidate) (same, remoded bool) {
	size := c.fi.Size()
	if c.kind != "" {
		size = 0
	}
	same = rec.Kind == c.kind && rec.Size == size && rec.LinkTarget() == c.target &&
		rec.MTime == c.fi.ModTime().UTC().Format(time.RFC3339Nano)
	remoded = rec.Mode != modeString(c.fi)
	if c.owner.known && (rec.UID == nil || *rec.UID != c.owner.uid || rec.GID == nil || *rec.GID != c.owner.gid) {
		remoded = true
	}
	if remoded && c.kind != "" {
		same = false
	}
	return same, remoded
}

// modeString is fi's mode as a manifest records it.
func modeString(fi fs.FileInfo) string { return fmt.Sprintf("%04o", tarMode(fi)) }

// A listed is one path of the list.
type listed struct {
	candidate
	kept   bool   // an earlier attempt packed it
	reason string // why it is to be skipped, if it is
	err    error
}

// planSince reads the list of paths, compares each with what the earlier
// runs hold, and looks on disk for what the list does not name.
func (pl *packPlanner) planSince(ctx context.Context, r io.Reader, s *localSince) error {
	present := map[string]bool{} // names of earlier files that are still there
	links := map[string]bool{}   // listed names that are symbolic links
	absolute, relative := false, false

	var batch []*listed
	flush := func() error {
		each(ctx, batch, func(l *listed) { l.reason, l.err = inspect(&l.candidate) })
		if err := context.Cause(ctx); err != nil {
			return err
		}
		for _, l := range batch {
			if l.reason == "" && l.kind == packmanifest.KindSymlink {
				links[l.name] = true
			}
			if l.kept {
				continue
			}
			if l.reason != "" {
				pl.skip(l.path, l.name, l.key, l.reason, l.err)
				if l.reason != packmanifest.SkipMissing {
					present[l.name] = true
				}
				continue
			}
			rec := s.recs[l.name]
			if rec != nil {
				present[l.name] = true
				same, remoded := compare(rec, &l.candidate)
				if same {
					if remoded {
						s.remoded++
						s.recs[l.name] = remode(rec, &l.candidate)
					}
					continue
				}
			}
			s.pack = append(s.pack, l.candidate)
			if l.kind == "" {
				s.packBytes += l.fi.Size()
			}
		}
		batch = batch[:0]
		return nil
	}

	err := eachPath(r, func(path string) error {
		if filepath.IsAbs(path) {
			absolute = true
		} else {
			relative = true
		}
		c, kept, ok := pl.named(path)
		if !ok && !kept {
			return nil
		}
		batch = append(batch, &listed{candidate: c, kept: kept})
		if len(batch) == lookupBatch {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return err
	}

	// what the list does not name, or names but is gone
	var names []string
	for name := range s.recs {
		if !present[name] && !pl.kept[name] {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var mu sync.Mutex
	unknown := 0
	var firstErr error
	each(ctx, names, func(name string) {
		gone, err := isGone(name, links, absolute || !relative, relative || !absolute)
		mu.Lock()
		defer mu.Unlock()
		if gone {
			s.gone[name] = true
		}
		if err != nil {
			unknown++
			if firstErr == nil {
				firstErr = err
			}
		}
	})
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if unknown > 0 {
		log.Printf("unable to tell whether %s an earlier run holds still exist, so their records are kept: %s",
			plural(unknown, "file"), firstErr)
	}
	if err := s.checkGone(); err != nil {
		return err
	}

	carried := len(s.recs) - len(s.gone)
	for _, c := range s.pack {
		if s.recs[c.name] != nil {
			carried--
		}
	}
	log.Printf("compared the list with %s: %d new or changed (%s), %d unchanged or carried, %d of them with "+
		"a new mode or owner, %d deleted", s.what, len(s.pack), bytesize.Size(s.packBytes), carried, s.remoded, len(s.gone))
	return nil
}

// checkGone refuses a run that finds none of the earlier files: a file
// system that is not mounted, or a list that names files another way, looks
// like that, and would leave a baseline with everything deleted.
func (s *localSince) checkGone() error {
	files, goneFiles := 0, 0
	example := ""
	for name, rec := range s.recs {
		if rec.Kind == packmanifest.KindDir {
			continue
		}
		files++
		if s.gone[name] {
			goneFiles++
			if example == "" || rec.Key < example {
				example = rec.Key
			}
		}
	}
	if files == 0 || goneFiles < files {
		return nil
	}
	return fmt.Errorf("none of the %s %s holds exists any more, the first being %s; check that the file system "+
		"is mounted, and that the list names files as the earlier run's did, by absolute path or relative to the "+
		"same directory; to archive a different set of files, leave out -since", plural(files, "file"), s.what, example)
}

// isGone looks for an earlier file on disk: as an absolute path, as one
// relative to the current directory, or as both when the list does not say
// which it would be.  A file beneath a listed symbolic link is gone, for
// all that the link may lead to one: the directory that held it is no more.
func isGone(name string, links map[string]bool, absolute, relative bool) (bool, error) {
	for i := range len(name) {
		if name[i] == '/' && links[name[:i]] {
			return true, nil
		}
	}
	var paths []string
	if absolute {
		paths = append(paths, absolutePath(name))
	}
	if relative {
		paths = append(paths, filepath.FromSlash(name))
	}
	for _, p := range paths {
		_, err := os.Lstat(p)
		if err == nil {
			return false, nil
		}
		// ENOTDIR: a directory above it is now a file
		if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return false, err
		}
	}
	return true, nil
}

// absolutePath is the absolute path a member name was made from.
func absolutePath(name string) string {
	p := filepath.FromSlash(name)
	if filepath.IsAbs(p) {
		return p // on Windows, a drive letter is part of the name
	}
	return string(filepath.Separator) + p
}

// remode is rec with c's mode and owner.
func remode(rec *packmanifest.BaselineRecord, c *candidate) *packmanifest.BaselineRecord {
	n := *rec
	n.Mode, n.User, n.Group = modeString(c.fi), c.owner.user, c.owner.group
	n.UID, n.GID = nil, nil
	if c.owner.known {
		uid, gid := c.owner.uid, c.owner.gid
		n.UID, n.GID = &uid, &gid
	}
	return &n
}

// each calls fn for every item, several at a time, until ctx is canceled.
func each[T any](ctx context.Context, items []T, fn func(T)) {
	next := make(chan T)
	var wg sync.WaitGroup
	for range min(lookupConcurrency, len(items)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range next {
				fn(it)
			}
		}()
	}
	defer wg.Wait()
	defer close(next)
	for _, it := range items {
		select {
		case next <- it:
		case <-ctx.Done():
			return
		}
	}
}

// eachPath calls fn with each path of the NUL-separated list r.
func eachPath(r io.Reader, fn func(path string) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	sc.Split(nullist.Split())
	for sc.Scan() {
		if path := sc.Text(); path != "" {
			if err := fn(path); err != nil {
				return err
			}
		}
	}
	if err := sc.Err(); errors.Is(err, nullist.ErrNoNUL) {
		return fmt.Errorf("reading input: %w: %s", err, nullist.PathHint)
	} else if err != nil {
		return fmt.Errorf("reading input: %w", err)
	}
	return nil
}

// keys adds the member keys of the earlier files to have, which may already
// give some of them to other names.
func (s *localSince) keys(have map[string]string) {
	for name, rec := range s.recs {
		if _, taken := have[rec.Key]; !taken && collidable(rec.Key) {
			have[rec.Key] = name
		}
	}
}

// writeLocalBaseline writes and uploads the baseline and deletions of a run
// of local files whose volumes, built, are all committed.
func writeLocalBaseline(ctx context.Context, uploader *Uploader, opts *Options, started time.Time,
	s *localSince, built []*builtVolume) (*baselineResult, error) {

	state := make(map[string]*packmanifest.BaselineRecord, len(s.recs))
	for name, rec := range s.recs {
		state[name] = rec
	}
	for _, bv := range built {
		err := bv.eachMember(func(m *packmanifest.MemberRecord) error {
			state[m.Name()] = baselineOf(opts.RunPrefix, m)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("writing the baseline: %w", err)
		}
	}
	names := make([]string, 0, len(state))
	for name := range state {
		names = append(names, name)
	}
	sort.Strings(names)

	return uploadBaseline(ctx, uploader, opts, started, func(keep, drop func(*packmanifest.BaselineRecord) error) error {
		for _, name := range names {
			write := keep
			if s.gone[name] {
				write = drop
			}
			if err := write(state[name]); err != nil {
				return err
			}
		}
		return nil
	})
}
