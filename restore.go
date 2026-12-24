package main

// Restoring many files: -extract -o DIR without one -member.
//
// The order is chosen so that nothing is ever half done or misdirected:
//
//   - directories are created first, private to the restorer
//   - each file is written to a temporary file beside its place, checked
//     against the manifest's SHA-256, then renamed into place
//   - symbolic links are created once every file is in place, so that no
//     file can be written through one
//   - directories get their mode, owner and mtime last, deepest first, since
//     adding an entry to a directory changes its mtime
//
// Each volume's members are read in offset order.  Members close together
// are read with one GET, and a stretch of the volume holding nothing wanted
// is not read.  A failure is confined to the members it affects.
//
// Standard output gets one line per member:
//
//	restored<TAB><key>
//	kept<TAB><key>
//	FAIL<TAB><key><TAB><reason>
//
// A restored or kept member whose name could not be used as it is has a
// third field, the path it was given.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// restoreGap is the most unwanted data read through to reach the next
// wanted member, rather than asking for it with a GET of its own.
const restoreGap = 8 << 20

// restoreCommits is how many restored files may be waiting on the file
// system to be made durable and renamed at once.  With small files this wait
// is most of a restore's time.  On a local btrfs, 64 restored 20,000 files
// 1.8 times as fast as 16 did, and 256 no faster than 64.
const restoreCommits = 64

// maxListedFailures is how many failures the closing log repeats.
const maxListedFailures = 20

// A restorer carries out a restore plan.
type restorer struct {
	ctx    context.Context
	stop   context.CancelCauseFunc
	opts   *Options
	stdout io.Writer

	commits chan struct{}
	wg      sync.WaitGroup

	mu        sync.Mutex
	files     int
	bytes     int64
	entries   int // directories and links
	kept      int
	failed    int
	failures  []string // the first few, for the closing log
	unreached int      // not tried, because the restore stopped
}

// runRestore restores many files and returns the exit status.
func runRestore(ctx context.Context, opts *Options, stdin io.Reader, stdout io.Writer) int {
	code, err := restoreAll(ctx, opts, stdin, stdout)
	if err != nil {
		log.Printf("restore %s/%s: %s; nothing was restored", opts.bucket, opts.RunPrefix, err)
		return exitFailure
	}
	return code
}

// restoreAll plans and carries out a restore.  An error means that nothing
// was written.
func restoreAll(ctx context.Context, opts *Options, stdin io.Reader, stdout io.Writer) (int, error) {
	if fi, err := os.Stat(opts.Output); err != nil {
		return 0, fmt.Errorf("-o must be an existing directory: %w", err)
	} else if !fi.IsDir() {
		return 0, fmt.Errorf("-o must be an existing directory, and %s is not one", opts.Output)
	}

	var list []string
	if opts.Member == "-" {
		var err error
		if list, err = readMemberList(stdin); err != nil {
			return 0, err
		}
	}

	arch, err := loadArchive(ctx, opts)
	if err != nil {
		return 0, err
	}
	items, missing, err := arch.choose(opts, list)
	if err != nil {
		return 0, err
	}
	place(items, opts.Output)
	dirs, err := survey(ctx, items, opts.Output, opts.Overwrite)
	if err != nil {
		return 0, err
	}

	if list == nil && opts.srcFilter == nil {
		if n := arch.notPacked(); n > 0 {
			log.Printf("%d paths were skipped when the archive was packed, so it does not hold them; "+
				"its manifests say why", n)
		}
	}

	for _, n := range arch.notes {
		log.Print(n)
	}

	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	r := &restorer{ctx: ctx, stop: stop, opts: opts, stdout: stdout,
		commits: make(chan struct{}, restoreCommits)}

	for _, m := range missing {
		r.failKey(m.label, m.reason)
	}

	var nfiles, nentries int
	var nbytes int64
	volumes := map[string][]*restoreItem{}
	var empty, links []*restoreItem
	for _, it := range items {
		if it.action == restoreIt {
			if err := checkMember(it.m); err != nil {
				it.action, it.reason = restoreBad, err.Error()
			}
		}
		switch it.action {
		case restoreBad:
			r.fail(it, errors.New(it.reason))
			continue
		case restoreNot:
			if it.m.Kind != packmanifest.KindDir || opts.DryRun {
				r.keep(it)
			}
			continue
		}
		switch {
		case it.m.Kind == packmanifest.KindDir:
			nentries++
		case it.m.Kind == packmanifest.KindSymlink:
			nentries++
			links = append(links, it)
		case it.m.Size == 0:
			nfiles++
			empty = append(empty, it)
		default:
			nfiles++
			nbytes += it.m.Size
			volumes[it.m.Volume] = append(volumes[it.m.Volume], it)
		}
		if opts.DryRun {
			r.line("restore", it)
		}
	}

	what := fmt.Sprintf("%d files (%s) from %d volumes, and %d directories and links, to %s",
		nfiles, bytesize.Size(nbytes), len(volumes), nentries, opts.Output)
	if opts.DryRun {
		log.Printf("would restore %s; %d already there, %d cannot be restored", what, r.kept, r.failed)
		return r.finish(arch), nil
	}
	log.Printf("restoring %s", what)

	made := r.makeDirs(items, dirs, arch)
	ready := func(items []*restoreItem) []*restoreItem {
		var ok []*restoreItem
		for _, it := range items {
			if err := made.err(parentOf(it.rel)); err != nil {
				r.fail(it, err)
			} else {
				ok = append(ok, it)
			}
		}
		return ok
	}

	for _, it := range ready(empty) {
		if r.ctx.Err() != nil {
			r.skip(1)
			continue
		}
		r.file(eofReader{}, it, nil)
	}
	keys := make([]string, 0, len(volumes))
	for key := range volumes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	sem := make(chan struct{}, max(opts.ConcurrentObjects, 1))
	var readers sync.WaitGroup
	for _, key := range keys {
		members := ready(volumes[key])
		sem <- struct{}{}
		readers.Add(1)
		go func() {
			defer readers.Done()
			defer func() { <-sem }()
			r.volume(key, members)
		}()
	}
	readers.Wait()
	r.wg.Wait()

	for _, it := range ready(links) {
		if r.ctx.Err() != nil {
			r.skip(1)
			continue
		}
		if err := r.link(it); err != nil {
			r.fail(it, err)
		} else {
			r.done(it)
		}
	}
	made.finish(r)

	log.Printf("restored %d files (%s) and %d directories and links to %s; %d already there, %d failed",
		r.files, bytesize.Size(r.bytes), r.entries, opts.Output, r.kept, r.failed)
	// said before the start too, but that can be a long way up by now
	for _, n := range arch.notes {
		log.Print(n)
	}
	return r.finish(arch), nil
}

// finish logs what went wrong and returns the exit status.
func (r *restorer) finish(arch *archive) int {
	code := exitOK
	if r.failed > 0 {
		code = exitFailure
		for _, f := range r.failures {
			log.Printf("not restored: %s", f)
		}
		if n := r.failed - len(r.failures); n > 0 {
			log.Printf("and %d more, on the lines of standard output that begin with FAIL", n)
		}
	}
	if r.unreached > 0 {
		code = exitFailure
		log.Printf("the restore stopped with %d members not tried: %s", r.unreached, context.Cause(r.ctx))
	}
	if arch.problems > 0 {
		code = exitFailure
		log.Printf("%d runs or patches could not be used, as logged above, so the restore is not complete", arch.problems)
	}
	return code
}

// line reports one member that did not fail.
func (r *restorer) line(verb string, it *restoreItem) {
	extra := ""
	if !strings.HasSuffix("/"+it.name, "/"+it.rel) {
		label, _ := memberLabel(it.rel)
		extra = "\t" + label
	}
	fmt.Fprintf(r.stdout, "%s\t%s%s\n", verb, it.m.Key, extra)
}

func (r *restorer) keep(it *restoreItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kept++
	r.line("kept", it)
}

func (r *restorer) done(it *restoreItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if it.m.Kind == "" {
		r.files++
		r.bytes += it.m.Size
	} else {
		r.entries++
	}
	r.line("restored", it)
}

func (r *restorer) fail(it *restoreItem, err error) { r.failKey(it.m.Key, oneLine(err.Error())) }

func (r *restorer) failKey(key, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed++
	if len(r.failures) < maxListedFailures {
		r.failures = append(r.failures, key+": "+reason)
	}
	fmt.Fprintf(r.stdout, "FAIL\t%s\t%s\n", key, reason)
}

// skip counts members not tried because the restore stopped.
func (r *restorer) skip(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unreached += n
}

// checkMember refuses a member record that cannot be right.
func checkMember(m *packmanifest.MemberRecord) error {
	if m.Kind != "" {
		return checkEntry(m)
	}
	if sum, err := hex.DecodeString(m.SHA256); err != nil || len(sum) != sha256.Size {
		return fmt.Errorf("manifest has an invalid sha256 %q", m.SHA256)
	}
	if m.Size < 0 || m.Offset < 0 || m.Offset+m.Size < 0 {
		return errors.New("manifest has an invalid size or offset")
	}
	return nil
}

// madeDirs are the directories a restore uses or creates.
type madeDirs struct {
	list []*madeDir // parents before what they hold
	byID map[string]*madeDir
}

type madeDir struct {
	rel  string
	path string
	m    *packmanifest.MemberRecord // the attributes to give it, or nil
	item *restoreItem               // nil if it was not selected itself
	err  error
}

func (d *madeDirs) err(rel string) error {
	if e := d.byID[rel]; e != nil {
		return e.err
	}
	return nil
}

// makeDirs creates every directory the restore needs.  One the archive
// records gets its recorded attributes at the end, if it was selected or
// was created here to hold something that was; until then it is private.
// One the archive does not record is created as mkdir does.
func (r *restorer) makeDirs(items []*restoreItem, state map[string]dirState, arch *archive) *madeDirs {
	made := &madeDirs{byID: map[string]*madeDir{}}
	add := func(rel string) *madeDir {
		d := made.byID[rel]
		if d == nil {
			d = &madeDir{rel: rel, path: filepath.Join(r.opts.Output, filepath.FromSlash(rel))}
			made.byID[rel] = d
			made.list = append(made.list, d)
		}
		return d
	}

	filling := map[string]bool{} // directories something will be put in
	for _, it := range items {
		if it.action == restoreBad {
			continue
		}
		isDir := it.m.Kind == packmanifest.KindDir
		if isDir {
			d := add(it.rel)
			d.m, d.item = it.m, it
		}
		if it.action == restoreNot {
			continue
		}
		filling[parentOf(it.rel)] = true

		// a name and its path have the same components from the end, so
		// each parent's path pairs with a parent's name
		name := it.name
		for rel := parentOf(it.rel); rel != ""; rel = parentOf(rel) {
			name = parentOf(name)
			if made.byID[rel] != nil && made.byID[rel].m != nil {
				continue
			}
			d := add(rel)
			if m := arch.members[name]; m != nil && !state[rel].exists &&
				m.Kind == packmanifest.KindDir && checkEntry(m) == nil {
				if _, clash := arch.clashes[name]; !clash {
					d.m = m
				}
			}
		}
	}
	sort.Slice(made.list, func(i, j int) bool { return made.list[i].rel < made.list[j].rel })

	for _, d := range made.list {
		if err := made.err(parentOf(d.rel)); err != nil {
			d.err = err
			continue
		}
		if st := state[d.rel]; st.exists {
			// a directory restored earlier may have been given a mode
			// that keeps its owner from adding to it
			if d.m != nil && filling[d.rel] && st.mode&0o300 != 0o300 {
				d.err = os.Chmod(d.path, st.mode.Perm()|0o700)
			}
			continue
		}
		mode := fs.FileMode(0o777)
		if d.m != nil {
			mode = 0o700
		}
		d.err = os.Mkdir(d.path, mode)
	}
	return made
}

// finish gives the directories their recorded attributes, deepest first,
// and reports those that were selected.  It runs even when the restore was
// stopped, so that no directory keeps the mode it was filled with.
func (d *madeDirs) finish(r *restorer) {
	for i := len(d.list) - 1; i >= 0; i-- {
		e := d.list[i]
		if e.err == nil && e.m != nil {
			restoreOwnerMode(e.path, e.m)
			if mtime, err := time.Parse(time.RFC3339Nano, e.m.MTime); err == nil {
				if err := os.Chtimes(e.path, mtime, mtime); err != nil {
					log.Printf("%s: cannot restore the mtime: %s", e.path, err)
				}
			}
		}
	}
	for _, e := range d.list {
		switch {
		case e.item == nil:
		case e.err != nil:
			r.fail(e.item, e.err)
		case e.item.action == restoreNot:
			r.keep(e.item)
		default:
			r.done(e.item)
		}
	}
}

// volume restores the items one volume holds.
func (r *restorer) volume(key string, items []*restoreItem) {
	sort.SliceStable(items, func(i, j int) bool { return items[i].m.Offset < items[j].m.Offset })
	for len(items) > 0 {
		n, end := 1, items[0].m.Offset+items[0].m.Size
		for n < len(items) && items[n].m.Offset >= end && items[n].m.Offset-end <= restoreGap {
			end = items[n].m.Offset + items[n].m.Size
			n++
		}
		r.stretch(key, items[:n], end)
		items = items[n:]
	}
}

// stretch restores items with one read of their volume, from the first
// item's data to end.
func (r *restorer) stretch(key string, items []*restoreItem, end int64) {
	pos := items[0].m.Offset
	rd := &resumingReader{ctx: r.ctx, opts: r.opts, key: key,
		attempts: max(r.opts.MaxAttempts, 1), pos: pos, end: end}
	defer rd.Close()

	buf := make([]byte, 256<<10)
	for i, it := range items {
		if r.ctx.Err() != nil {
			r.skip(len(items) - i)
			return
		}
		_, err := io.CopyN(io.Discard, rd, it.m.Offset-pos)
		if err == nil {
			err = r.file(rd, it, buf)
			pos = it.m.Offset + it.m.Size
		}
		if err == nil {
			continue
		}
		if r.ctx.Err() != nil {
			r.skip(len(items) - i)
			return
		}
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		for _, it := range items[i:] {
			r.fail(it, fmt.Errorf("reading %s: %w", key, err))
		}
		return
	}
}

// file restores one file from the next bytes of rd.  The error it returns
// is one of reading, after which rd is no use, and the item is then left to
// the caller to report; anything else that goes wrong is this file's alone,
// and is reported here with all its bytes read.
func (r *restorer) file(rd io.Reader, it *restoreItem, buf []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(it.path), ".s3up-extract-*")
	out := &stickyWriter{err: err}
	if err == nil {
		out.w = tmp
	}
	discard := func() {
		if tmp != nil {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}

	h := sha256.New()
	n, err := io.CopyBuffer(io.MultiWriter(h, out), io.LimitReader(rd, it.m.Size), buf)
	if err == nil && n != it.m.Size {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		discard()
		return err
	}
	if out.err != nil {
		discard()
		r.failWrite(it, out.err)
		return nil
	}
	want, _ := hex.DecodeString(it.m.SHA256)
	if got := h.Sum(nil); !bytes.Equal(got, want) {
		discard()
		r.fail(it, fmt.Errorf("sha256 %x does not match the manifest's %s", got, it.m.SHA256))
		return nil
	}

	// the file is good; making it durable is a wait on the file system,
	// so the volume's next member need not wait for it as well
	r.commits <- struct{}{}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer func() { <-r.commits }()
		err := finishFile(tmp, it.m)
		if err == nil {
			err = it.unchanged()
		}
		if err == nil {
			err = os.Rename(tmp.Name(), it.path)
		}
		if err != nil {
			discard()
			r.failWrite(it, err)
			return
		}
		r.done(it)
	}()
	return nil
}

// failWrite reports a file that could not be written, and stops the restore
// when the cause is a lack of space, which every later file would meet too.
func (r *restorer) failWrite(it *restoreItem, err error) {
	r.fail(it, err)
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		r.stop(err)
	}
}

// unchanged checks that what is at the item's path is still what the plan
// found there.  Something new there, which on a file system that ignores
// case can be another member, is never replaced.
func (it *restoreItem) unchanged() error {
	fi, err := os.Lstat(it.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	case it.was == nil:
		return fmt.Errorf("%s was created during the restore; refusing to replace it", it.path)
	case !os.SameFile(fi, it.was) || fi.Size() != it.was.Size() || !fi.ModTime().Equal(it.was.ModTime()):
		return fmt.Errorf("%s changed during the restore; refusing to replace it", it.path)
	}
	return nil
}

// link creates a symbolic link.  One that replaces something is made beside
// it and renamed over it.
func (r *restorer) link(it *restoreItem) error {
	at := it.path
	if it.was != nil {
		var id [8]byte
		rand.Read(id[:])
		at = filepath.Join(filepath.Dir(it.path), ".s3up-extract-"+hex.EncodeToString(id[:]))
	}
	if err := placeLink(at, it.m); err != nil {
		return err
	}
	if it.was == nil {
		return nil
	}
	err := it.unchanged()
	if err == nil {
		err = os.Rename(at, it.path)
	}
	if err != nil {
		os.Remove(at)
	}
	return err
}

// A stickyWriter passes writes to w until one fails, then keeps the error
// and discards the rest, so that a copy into it fails only on its reader.
type stickyWriter struct {
	w   io.Writer
	err error
}

func (s *stickyWriter) Write(p []byte) (int, error) {
	if s.err == nil {
		_, s.err = s.w.Write(p)
	}
	return len(p), nil
}
