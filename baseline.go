package main

// Baselines.
//
// This file is for runs that read from S3; see pack_since_local.go for
// those of local files.
//
// A run that lists a source prefix records, as <prefix>baseline.jsonl.gz,
// every object it takes to exist in the source and which run holds its
// copy.  A later run given -since reads that baseline and packs only what
// is new or changed, carrying forward the record of everything else, and
// records the objects it finds gone in <prefix>deleted.jsonl.gz.
//
// The work is done in two passes over a sorted file of decisions, so that
// memory does not grow with the number of objects.  The first pass merges
// the listing with the earlier baseline, both sorted by name: an object in
// both is carried if its ETag and size are unchanged, or if the filters now
// leave it out, since a change of filters is not a change in the source;
// one only in the listing is new if the filters take it; one only in the
// baseline is deleted if the listing covered where it would be, and
// carried otherwise.  -max-bytes then chooses which new and changed
// objects to take, starting at the cursor the earlier run left and
// wrapping round, so that a staged copy reaches every object in turn.  The
// second pass, once the volumes are committed, writes the new baseline:
// each object the run captured gets a record naming this run, and every
// other object keeps the record it had, if any.

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// Kinds of decision.
const (
	kindNew     = iota + 1 // in the listing only, and taken by the filters
	kindChanged            // in both, taken, with another ETag or size
	kindCarried            // in the baseline, and kept as it was
	kindDeleted            // in the baseline, and gone from the listing
	kindMarker             // a directory marker the filters take
)

// decision is what the merge decided about one name.
type decision struct {
	Kind int
	Obj  *s3src.Object                // the listed object, for new and changed
	Old  *packmanifest.BaselineRecord // the earlier record, if any
}

func (d *decision) name() string {
	if d.Obj != nil {
		return d.Obj.Name()
	}
	return d.Old.Name()
}

// candidate reports whether the run would pack d's object, if the budget
// allows.
func (d *decision) candidate() bool { return d.Kind == kindNew || d.Kind == kindChanged }

// selection says which candidates a byte budget takes: those from the
// cursor up to tailStop, and, if the budget lasted to the end, those from
// the start up to headStop.  A stop of "" with its flag unset means none
// was reached.
type selection struct {
	all         bool
	cursor      string
	tailStop    string
	tailStopped bool
	headStop    string
	headStopped bool
}

func (s *selection) selected(name string) bool {
	switch {
	case s.all:
		return true
	case name >= s.cursor:
		return !s.tailStopped || name < s.tailStop
	case s.tailStopped:
		return false
	default:
		return !s.headStopped || name < s.headStop
	}
}

// next is the name of the first candidate left out, where the next run
// starts, or "" if none was.
func (s *selection) next() string {
	switch {
	case s.tailStopped:
		return s.tailStop
	case s.headStopped:
		return s.headStop
	}
	return ""
}

// decisions is the sorted file of decisions a merge wrote, and what it
// counted.
type decisions struct {
	path string

	since          *packmanifest.RunRecord // the earlier run, if any
	candidates     int
	candidateBytes int64
	carried        int
	deleted        int

	sel           selection
	taken         int
	takenBytes    int64
	deferred      int
	deferredBytes int64
}

// each calls fn with every decision, in name order.
func (d *decisions) each(fn func(*decision) error) error {
	fh, err := os.Open(d.path)
	if err != nil {
		return err
	}
	defer fh.Close()
	dec := gob.NewDecoder(bufio.NewReaderSize(fh, 1<<20))
	for {
		var dc decision
		if err := dec.Decode(&dc); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("reading %s: %w", d.path, err)
		}
		if err := fn(&dc); err != nil {
			return err
		}
	}
}

func (d *decisions) remove() {
	if d != nil {
		os.Remove(d.path)
	}
}

// prepareBaseline reads the -since run's record, merges the source listing
// with its baseline, and chooses what -max-bytes takes.
func prepareBaseline(ctx context.Context, opts *Options) (*decisions, error) {
	var prev *baselineStream
	var since *packmanifest.RunRecord
	if opts.Since != "" {
		var err error
		if since, err = loadSince(ctx, opts); err != nil {
			return nil, err
		}
		if prev, err = openBaseline(ctx, opts, opts.Since, packmanifest.BaselineName, since.BaselineSHA256); err != nil {
			return nil, fmt.Errorf("-since: %w", err)
		}
		defer prev.Close()
	}

	d, err := mergeBaseline(ctx, opts, prev)
	if err != nil {
		return nil, err
	}
	d.since = since
	cursor := ""
	if since != nil {
		cursor = since.CursorName()
	}
	if err := d.choose(opts.MaxBytes, cursor); err != nil {
		d.remove()
		return nil, err
	}
	return d, nil
}

// loadSince reads the run record of the -since run and checks that its
// baseline can be followed.
func loadSince(ctx context.Context, opts *Options) (*packmanifest.RunRecord, error) {
	key := opts.Since + packmanifest.FileName
	c := opts.s3.Get()
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(opts.bucket), Key: aws.String(key)})
	opts.s3.Put(c)
	if err != nil {
		if s3src.StatusOf(err) == http.StatusNotFound {
			return nil, fmt.Errorf("-since %s/%s has no manifest; it names a run that did not finish, or no run at all",
				opts.bucket, opts.Since)
		}
		return nil, fmt.Errorf("-since: reading %s/%s: %w", opts.bucket, key, err)
	}
	defer out.Body.Close()
	run, err := packmanifest.ReadRun(out.Body)
	if err != nil {
		return nil, fmt.Errorf("-since: %s/%s: %w", opts.bucket, key, err)
	}
	switch {
	case run.Source != opts.sourceName():
		return nil, fmt.Errorf("-since %s/%s read from %s, not %s; a run follows only a baseline of the same source",
			opts.bucket, opts.Since, describeSource(run.Source), describeSource(opts.sourceName()))
	case run.BaselineSHA256 == "":
		return nil, fmt.Errorf("-since %s/%s has no baseline; it was written before s3up kept them",
			opts.bucket, opts.Since)
	}
	return run, nil
}

// baselineStream reads an earlier run's baseline object, checking its
// SHA-256 against the run record once it is read to the end.
type baselineStream struct {
	where string
	want  string
	body  io.ReadCloser
	raw   io.Reader
	sum   hash.Hash
	r     *packmanifest.BaselineReader
}

// openBaseline opens name, the baseline or deletions, of the run at prefix.
func openBaseline(ctx context.Context, opts *Options, prefix, name, want string) (*baselineStream, error) {
	key := prefix + name
	where := opts.bucket + "/" + key
	c := opts.s3.Get()
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(opts.bucket), Key: aws.String(key)})
	opts.s3.Put(c)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", where, err)
	}
	sum := sha256.New()
	raw := io.TeeReader(out.Body, sum)
	r, err := packmanifest.NewBaselineReader(raw)
	if err != nil {
		out.Body.Close()
		return nil, fmt.Errorf("%s: %w", where, err)
	}
	return &baselineStream{where: where, want: want, body: out.Body, raw: raw, sum: sum, r: r}, nil
}

// Next returns the next record, or nil once the baseline is read to the end
// and found to be the one the run record names.
func (b *baselineStream) Next() (*packmanifest.BaselineRecord, error) {
	if b == nil {
		return nil, nil
	}
	rec, err := b.r.Next()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", b.where, err)
	}
	if rec != nil {
		return rec, nil
	}
	if _, err := io.Copy(io.Discard, b.raw); err != nil {
		return nil, fmt.Errorf("reading %s: %w", b.where, err)
	}
	if got := hex.EncodeToString(b.sum.Sum(nil)); got != b.want {
		return nil, fmt.Errorf("%s has SHA-256 %s, but its run's manifest records %s", b.where, got, b.want)
	}
	return nil, nil
}

func (b *baselineStream) Close() {
	b.r.Close()
	b.body.Close()
}

// mergeBaseline merges the source listing with prev, which may be nil, into
// a file of decisions.
func mergeBaseline(ctx context.Context, opts *Options, prev *baselineStream) (d *decisions, err error) {
	fh, err := os.CreateTemp(opts.UseTempDir, "*.decisions")
	if err != nil {
		return nil, err
	}
	d = &decisions{path: fh.Name()}
	defer func() {
		if cerr := fh.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			d.remove()
			d = nil
		}
	}()
	bw := bufio.NewWriterSize(fh, 1<<20)
	enc := gob.NewEncoder(bw)

	l := &s3src.Lister{
		Pool:       opts.src,
		Bucket:     opts.srcLoc.Bucket,
		Prefix:     opts.srcLoc.Key,
		Filter:     opts.srcFilter,
		Unfiltered: true,
	}
	// a name the listing could have returned, but did not, is gone
	covered := opts.srcLoc.Bucket + "/" + l.ListPrefix()
	namePrefix := opts.srcLoc.Bucket + "/" + opts.srcLoc.Key

	emit := func(dc decision) error {
		switch dc.Kind {
		case kindNew, kindChanged:
			d.candidates++
			d.candidateBytes += dc.Obj.Size
		case kindCarried:
			d.carried++
		case kindDeleted:
			d.deleted++
		}
		return enc.Encode(&dc)
	}

	old, err := prev.Next()
	if err != nil {
		return nil, err
	}
	// flush emits the earlier records that sort before name, or all of
	// them when name is ""
	flush := func(name string) error {
		for old != nil && (name == "" || old.Name() < name) {
			kind := kindCarried
			if strings.HasPrefix(old.Name(), covered) {
				kind = kindDeleted
			}
			if !strings.HasPrefix(old.Name(), namePrefix) {
				return fmt.Errorf("-since baseline holds %q, which is not under %s", old.Name(), opts.Source)
			}
			if err := emit(decision{Kind: kind, Old: old}); err != nil {
				return err
			}
			if old, err = prev.Next(); err != nil {
				return err
			}
		}
		return nil
	}

	err = l.Each(ctx, func(o s3src.Object) error {
		name := o.Name()
		if err := flush(name); err != nil {
			return err
		}
		var b *packmanifest.BaselineRecord
		if old != nil && old.Name() == name {
			b = old
			var err error
			if old, err = prev.Next(); err != nil {
				return err
			}
		}
		takes := opts.srcFilter == nil ||
			opts.srcFilter.Match(strings.TrimPrefix(o.Key, opts.srcLoc.Key), o.Size, o.LastModified)
		obj := o
		switch {
		case o.DirMarker():
			// never packed, and so never in a baseline, but passed
			// on so that the run records it as skipped
			if takes {
				return emit(decision{Kind: kindMarker, Obj: &obj})
			}
			return nil
		case b != nil && (!takes || (b.ETag == o.ETag && b.Size == o.Size)):
			return emit(decision{Kind: kindCarried, Old: b})
		case b != nil:
			return emit(decision{Kind: kindChanged, Obj: &obj, Old: b})
		case takes:
			return emit(decision{Kind: kindNew, Obj: &obj})
		}
		return nil
	})
	if err == nil {
		err = flush("")
	}
	if err == nil {
		err = bw.Flush()
	}
	if err != nil {
		return nil, err
	}
	return d, nil
}

// choose decides which candidates a budget of maxBytes takes, starting at
// cursor and wrapping round.  Every run takes at least one candidate, even
// one larger than the whole budget, so that the cursor always moves on.
func (d *decisions) choose(maxBytes int64, cursor string) error {
	d.sel = selection{cursor: cursor}
	if maxBytes <= 0 {
		d.sel.all = true
		d.taken, d.takenBytes = d.candidates, d.candidateBytes
		return nil
	}

	take := func(dc *decision, stop *string, stopped *bool) {
		if *stopped {
			return
		}
		if d.taken > 0 && d.takenBytes+dc.Obj.Size > maxBytes {
			*stop, *stopped = dc.name(), true
			return
		}
		d.taken++
		d.takenBytes += dc.Obj.Size
	}
	err := d.each(func(dc *decision) error {
		if dc.candidate() && dc.name() >= cursor {
			take(dc, &d.sel.tailStop, &d.sel.tailStopped)
		}
		return nil
	})
	if err == nil && cursor != "" && !d.sel.tailStopped {
		err = d.each(func(dc *decision) error {
			if dc.candidate() && dc.name() < cursor {
				take(dc, &d.sel.headStop, &d.sel.headStopped)
			}
			return nil
		})
	}
	if err != nil {
		return err
	}
	d.deferred = d.candidates - d.taken
	d.deferredBytes = d.candidateBytes - d.takenBytes
	return nil
}

// logPlan says what the merge and the budget decided.
func (d *decisions) logPlan(opts *Options) {
	what := "no earlier baseline"
	if opts.Since != "" {
		what = fmt.Sprintf("the baseline of %s/%s", opts.bucket, opts.Since)
	}
	log.Printf("compared %s with %s: %d new or changed (%s), %d unchanged or carried, %d deleted",
		opts.Source, what, d.candidates, bytesize.Size(d.candidateBytes), d.carried, d.deleted)
	if d.deferred > 0 {
		log.Printf("-max-bytes %s takes %d of them (%s) and defers %d (%s) to a later run, from %q",
			bytesize.Size(opts.MaxBytes), d.taken, bytesize.Size(d.takenBytes),
			d.deferred, bytesize.Size(d.deferredBytes), d.sel.next())
	} else if opts.MaxBytes > 0 && d.takenBytes > opts.MaxBytes {
		log.Printf("-max-bytes %s is smaller than the one object taken, %s, which is taken all the same",
			bytesize.Size(opts.MaxBytes), bytesize.Size(d.takenBytes))
	}
}

// planBaseline places the candidates the budget takes, in name order.
func (pl *packPlanner) planBaseline() error {
	d := pl.dec
	return d.each(func(dc *decision) error {
		if dc.Kind == kindMarker || (dc.candidate() && d.sel.selected(dc.name())) {
			return pl.addObject(*dc.Obj, false)
		}
		return nil
	})
}

// baselineResult is what writing a baseline produced, for the run record.
type baselineResult struct {
	baselineSHA256 string
	deletedSHA256  string
	baseline       int
	deleted        int
}

// errStopMembers stops a member stream whose reader has gone.
var errStopMembers = errors.New("member stream stopped")

// writeBaseline writes and uploads the baseline and deletions of a run
// whose volumes are all committed.  built lists the run's volumes, the
// first resumed of them kept from earlier attempts.
func writeBaseline(ctx context.Context, uploader *Uploader, opts *Options, started time.Time,
	d *decisions, built []*builtVolume, resumed int) (*baselineResult, error) {

	// the members of earlier attempts, by name, with those that lead a
	// volume this attempt carried on; this attempt's come in name order,
	// as they were planned
	kept := map[string]*packmanifest.MemberRecord{}
	for _, bv := range built[:resumed] {
		for i := range bv.members {
			kept[bv.members[i].Name()] = &bv.members[i]
		}
	}
	for _, bv := range built[resumed:] {
		i := 0
		err := bv.eachMember(func(m *packmanifest.MemberRecord) error {
			if i >= bv.adopted {
				return errStopMembers
			}
			i++
			c := *m
			kept[c.Name()] = &c
			return nil
		})
		if err != nil && !errors.Is(err, errStopMembers) {
			return nil, fmt.Errorf("writing the baseline: %w", err)
		}
	}
	members := make(chan *packmanifest.MemberRecord)
	done := make(chan struct{})
	streamErr := make(chan error, 1)
	go func() {
		defer close(members)
		for _, bv := range built[resumed:] {
			i := 0
			err := bv.eachMember(func(m *packmanifest.MemberRecord) error {
				if i++; i <= bv.adopted {
					return nil
				}
				select {
				case members <- m:
					return nil
				case <-done:
					return errStopMembers
				}
			})
			if err != nil {
				streamErr <- err
				return
			}
		}
		streamErr <- nil
	}()
	defer close(done)

	return uploadBaseline(ctx, uploader, opts, started, func(keep, drop func(*packmanifest.BaselineRecord) error) error {
		cur := <-members
		err := d.each(func(dc *decision) error {
			switch dc.Kind {
			case kindCarried:
				return keep(dc.Old)
			case kindDeleted:
				return drop(dc.Old)
			case kindMarker:
				return nil
			}
			name := dc.name()
			m := kept[name]
			if cur != nil && cur.Name() < name {
				return fmt.Errorf("member %q is not one the run planned", cur.Name())
			}
			if cur != nil && cur.Name() == name {
				m, cur = cur, <-members
			}
			switch {
			case m != nil:
				return keep(baselineOf(opts.RunPrefix, m))
			case dc.Old != nil:
				// not captured: deferred, or skipped
				return keep(dc.Old)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if cur != nil {
			return fmt.Errorf("member %q is not one the run planned", cur.Name())
		}
		return <-streamErr
	})
}

// uploadBaseline writes a run's baseline and deletions and uploads both.
// write gives the records in name order, those of what exists to keep and
// those of what is gone to drop.
func uploadBaseline(ctx context.Context, uploader *Uploader, opts *Options, started time.Time,
	write func(keep, drop func(*packmanifest.BaselineRecord) error) error) (*baselineResult, error) {

	bw, err := packmanifest.NewWriter(opts.UseTempDir)
	if err != nil {
		return nil, err
	}
	defer bw.Discard()
	dw, err := packmanifest.NewWriter(opts.UseTempDir)
	if err != nil {
		return nil, err
	}
	defer dw.Discard()

	res := &baselineResult{}
	detected := started.Format(time.RFC3339Nano)
	err = write(func(rec *packmanifest.BaselineRecord) error {
		res.baseline++
		return bw.Write(rec)
	}, func(rec *packmanifest.BaselineRecord) error {
		res.deleted++
		return dw.Write(&packmanifest.DeletedRecord{BaselineRecord: *rec, Detected: detected})
	})
	if err != nil {
		return nil, fmt.Errorf("writing the baseline: %w", err)
	}

	upload := func(w *packmanifest.Writer, name string) (string, error) {
		fh, err := w.Finish()
		if err != nil {
			return "", err
		}
		key := opts.RunPrefix + name
		up := <-uploader.Upload(ctx, fh, opts.bucket, key)
		if up.Error != nil {
			return "", fmt.Errorf("unable to upload %s/%s: %w", opts.bucket, key, up.Error)
		}
		return w.SHA256(), nil
	}
	if res.baselineSHA256, err = upload(bw, packmanifest.BaselineName); err != nil {
		return nil, err
	}
	if res.deletedSHA256, err = upload(dw, packmanifest.DeletedName); err != nil {
		return nil, err
	}
	return res, nil
}

// baselineOf is the baseline record of a member that run packed.
func baselineOf(run string, m *packmanifest.MemberRecord) *packmanifest.BaselineRecord {
	b := &packmanifest.BaselineRecord{
		Key:     m.Key,
		NameB64: m.NameB64,
		Size:    m.Size,
		MTime:   m.MTime,
		Run:     run,
	}
	if m.SourceETag != nil {
		b.ETag = *m.SourceETag
	} else {
		b.Kind, b.Target, b.TargetB64 = m.Kind, m.Target, m.TargetB64
		b.Mode, b.UID, b.GID, b.User, b.Group = m.Mode, m.UID, m.GID, m.User, m.Group
	}
	if m.VersionID != nil {
		b.VersionID = *m.VersionID
	}
	return b
}

// eachMember calls fn with each of bv's member records, from its spill file
// if it has one.
func (bv *builtVolume) eachMember(fn func(*packmanifest.MemberRecord) error) error {
	for i := range bv.members {
		if err := fn(&bv.members[i]); err != nil {
			return err
		}
	}
	if bv.spill == "" {
		return nil
	}
	fh, err := os.Open(bv.spill)
	if err != nil {
		return err
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	for sc.Scan() {
		var m packmanifest.MemberRecord
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			return fmt.Errorf("%s: %w", bv.spill, err)
		}
		if err := fn(&m); err != nil {
			return err
		}
	}
	return sc.Err()
}

// baselineCounts is what the closing line adds for a run that wrote a
// baseline.
func baselineCounts(run *packmanifest.RunRecord) string {
	if run.BaselineSHA256 == "" {
		return ""
	}
	if run.Source == "" {
		return fmt.Sprintf(", %d deleted", run.Deleted)
	}
	return fmt.Sprintf(", %d deleted, %d deferred (%s)", run.Deleted, run.Deferred, bytesize.Size(run.DeferredBytes))
}
