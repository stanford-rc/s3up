package main

// Pack mode: read a list of paths, write them into self-contained PAX tar
// volumes no larger than -volume-size, upload each volume through the
// Uploader, and upload a run manifest once every volume has been verified.
//
// A single planner goroutine assigns members to volumes in input order, so
// the assignment does not depend on concurrency.  It knows each member's
// exact size in the tar stream, because it writes the member's header to a
// counting writer, and rolls over to a new volume before a member would push
// the current one past -volume-size.  A member larger than -volume-size gets
// a volume to itself.
//
// Up to -concurrent-objects volumes are built at once.  Each is a tar.Writer
// feeding an io.Pipe whose read end is uploaded like any other stream.  Each
// member is checked against its planned size and mtime before its header is
// written (skipped if it changed), copied with a running SHA-256, and checked
// again afterwards; a member that changes during the copy fails its volume.
//
// Any volume failure cancels the run: the remaining volumes are abandoned,
// incomplete multi-part uploads are aborted, and no manifest is written, so
// the run prefix is left incomplete.  With -journal, each volume that was
// committed has a local record of its members, written just before the
// commit (see resume.go), so -resume can carry the run on from them, and
// the upload of each volume under way is described part by part and left
// in place, so -resume can carry it on too (see adopt.go); otherwise the
// prefix is safe to delete.

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/nullist"
	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// tarBlock is the tar record unit; member data is padded to it.
const tarBlock = 512

// tarTrailer is the size of the end-of-archive marker tar.Writer.Close
// writes: two zero blocks.
const tarTrailer = 2 * tarBlock

// plannedMember is one input assigned to a volume.
type plannedMember struct {
	path    string
	name    string // see packmanifest.MemberRecord
	key     string
	kind    string // packmanifest.KindDir or KindSymlink, or "" for a file
	target  string // a symbolic link's target
	owner   fileOwner
	hdr     *tar.Header
	hdrSize int64 // the bytes hdr takes in the tar stream
	size    int64
	modTime time.Time
	obj     *s3src.Object // the source object, if the input is one

	// stored is what the source stores with obj, set once obj is opened
	stored packmanifest.StoredHeaders
}

// plannedVolume is the set of members assigned to one volume.
type plannedVolume struct {
	number  int
	key     string
	members []*plannedMember
	size    int64 // planned bytes, including the trailer

	// adopt is the unfinished upload of an earlier attempt that this
	// volume carries on, members being those planned to follow it
	adopt *adoptedVolume
}

// countWriter counts the bytes written through it.
type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(b []byte) (int, error) {
	var n int
	var err error
	if c.w != nil {
		n, err = c.w.Write(b)
	} else {
		n = len(b)
	}
	c.n += int64(n)
	return n, err
}

// tarHeaderSize returns the bytes WriteHeader emits for hdr, including any
// PAX extended header.
func tarHeaderSize(hdr *tar.Header) (int64, error) {
	cw := &countWriter{}
	if err := tar.NewWriter(cw).WriteHeader(hdr); err != nil {
		return 0, err
	}
	return cw.n, nil
}

func padded(n int64) int64 {
	return (n + tarBlock - 1) / tarBlock * tarBlock
}

func volumeKey(prefix string, n int) string {
	return fmt.Sprintf("%svol_%06d.tar", prefix, n)
}

// memberName derives a member's name from its path: cleaned,
// slash-separated, with any leading '/' removed, its bytes otherwise as
// given.
func memberName(path string) (string, error) {
	name := filepath.ToSlash(filepath.Clean(path))
	name = strings.TrimLeft(name, "/")
	if name == "" || name == "." {
		return "", fmt.Errorf("path %q has no usable name", path)
	}
	return name, nil
}

// memberLabel derives the key a name is looked up by: the name itself when
// it is valid UTF-8 without control characters, and otherwise the name
// percent-encoded, '%' included, so that the label decodes back to the
// name.  A label is never sent as an object key, so it has no length limit.
func memberLabel(name string) (string, error) {
	if key, err := encodeKey(name, false); err == nil {
		return key, nil
	}
	return encodeKey(name, true)
}

// tarMode is the mode bits a tar header records for fi.
func tarMode(fi fs.FileInfo) int64 {
	mode := int64(fi.Mode().Perm())
	if fi.Mode()&fs.ModeSetuid != 0 {
		mode |= 0o4000
	}
	if fi.Mode()&fs.ModeSetgid != 0 {
		mode |= 0o2000
	}
	if fi.Mode()&fs.ModeSticky != 0 {
		mode |= 0o1000
	}
	return mode
}

// memberKind returns the kind of member a file of mode m becomes, and
// false for one that cannot be packed: a device, FIFO or socket.
func memberKind(m fs.FileMode) (string, bool) {
	switch {
	case m.IsRegular():
		return "", true
	case m.IsDir():
		return packmanifest.KindDir, true
	case m&fs.ModeSymlink != 0:
		return packmanifest.KindSymlink, true
	}
	return "", false
}

// newMemberHeader builds the header written for a member: a regular file,
// or for kind a directory or symbolic link to target, which have no data.
// The tar name and link target keep their exact bytes; where either is not
// valid UTF-8 the header is marked hdrcharset=BINARY, as PAX asks.
func newMemberHeader(key, tarName string, fi fs.FileInfo, owner fileOwner, kind, target string) *tar.Header {
	mtime := fi.ModTime().UTC()
	typ, size := byte(tar.TypeReg), fi.Size()
	switch kind {
	case packmanifest.KindDir:
		typ, size = tar.TypeDir, 0
	case packmanifest.KindSymlink:
		typ, size = tar.TypeSymlink, 0
	}
	hdr := &tar.Header{
		Typeflag: typ,
		Name:     tarName,
		Linkname: target,
		Size:     size,
		Mode:     tarMode(fi),
		ModTime:  mtime,
		Uid:      owner.uid,
		Gid:      owner.gid,
		Uname:    owner.user,
		Gname:    owner.group,
		Format:   tar.FormatPAX,
		PAXRecords: map[string]string{
			"S3UP.key":   key,
			"S3UP.mtime": mtime.Format(time.RFC3339Nano),
			"S3UP.size":  strconv.FormatInt(size, 10),
		},
	}
	if !utf8.ValidString(tarName) || !utf8.ValidString(target) {
		hdr.PAXRecords["hdrcharset"] = "BINARY"
	}
	return hdr
}

// collidable reports whether key is one that another name could also be
// given; see uniqueKey.
func collidable(key string) bool {
	return strings.Contains(key, "%") || strings.Contains(key, "~s3up")
}

// skippedRecord is the record of an input that never became a member.
func skippedRecord(path, name, key, reason string, err error) *packmanifest.SkippedRecord {
	shown := packmanifest.Printable(path)
	rec := &packmanifest.SkippedRecord{
		Type:    packmanifest.TypeSkipped,
		Key:     key,
		Path:    shown,
		PathB64: packmanifest.EncodeIfDiffers(path, shown),
		Reason:  reason,
	}
	if key != "" {
		rec.NameB64 = packmanifest.EncodeIfDiffers(name, key)
	}
	if err != nil {
		rec.Detail = err.Error()
	}
	return rec
}

// packPlanner reads inputs and emits volumes.
type packPlanner struct {
	opts    *Options
	skipped []packmanifest.SkippedRecord // inputs that never reached a volume
	failed  bool                         // a skip that must fail the run
	members int

	// kept are the names volumes kept by -resume already hold, and next
	// the number of the first volume to plan after them; adopted are the
	// unfinished uploads -resume carries on, to be filled before any new
	// volume is started
	kept    map[string]bool
	next    int
	adopted []*adoptedVolume

	// keys are the member keys taken, by kept volumes, by the runs a
	// patch belongs to, and by this run's members, with the names they
	// are for; names are the member names this run has seen, so that two
	// inputs with one name, as "/a" and "a" are, give one member
	keys  map[string]string
	names map[string]bool

	// dec is what a -source listing run decided to pack
	dec *decisions

	// since is what a run of local files with -since decided to pack
	since *localSince

	// the volume being filled, and the planning state behind it
	ctx       context.Context
	out       chan<- *plannedVolume
	cur       *plannedVolume
	namer     *tarNamer
	nextVol   int
	maxMember int64
}

// uniqueKey returns the key for name: key itself unless another name has
// it, and otherwise the first "<key>~s3up<N>" that is free or already
// name's.  A later patch's copy of a name so keeps the name's key, and
// supersedes the earlier copy.
//
// Only a key holding "%" or "~s3up" can be taken by another name: a label
// is the name itself unless it was percent-encoded, and a renamed key ends
// in "~s3up<N>".  Other keys are neither looked up nor kept, so that the
// set grows with the names that can collide rather than with the run.
func (pl *packPlanner) uniqueKey(key, name string) string {
	if !collidable(key) {
		return key
	}
	if pl.keys == nil {
		pl.keys = map[string]string{}
	}
	cand := key
	for i := 1; ; i++ {
		if owner, taken := pl.keys[cand]; !taken || owner == name {
			break
		}
		cand = fmt.Sprintf("%s~s3up%d", key, i)
	}
	pl.keys[cand] = name
	return cand
}

func (pl *packPlanner) skip(path, name, key, reason string, err error) {
	rec := *skippedRecord(path, name, key, reason, err)
	pl.skipped = append(pl.skipped, rec)
	if reason == packmanifest.SkipError {
		pl.failed = true
		log.Printf("skipping %s: %s", path, rec.Detail)
	} else if pl.opts.Verbose {
		log.Printf("skipping %s: %s", path, reason)
	}
}

// candidate is one input as the planner places it: a local file, or an
// object read from S3, in which case obj is set and path is its URL.
type candidate struct {
	path   string
	name   string
	key    string // the name's label, before uniqueKey
	kind   string // see plannedMember
	target string
	fi     fs.FileInfo
	owner  fileOwner
	obj    *s3src.Object
}

// objectInfo presents a source object as a file for the tar header: a
// regular file, mode 0644, last modified when the object was.
type objectInfo struct{ o *s3src.Object }

func (i objectInfo) Name() string       { return path.Base(i.o.Key) }
func (i objectInfo) Size() int64        { return i.o.Size }
func (i objectInfo) Mode() fs.FileMode  { return 0o644 }
func (i objectInfo) ModTime() time.Time { return i.o.LastModified }
func (i objectInfo) IsDir() bool        { return false }
func (i objectInfo) Sys() any           { return nil }

// headConcurrency bounds the lookups of a list of URLs in flight.
var headConcurrency = 16

// plan reads the inputs, local paths from r, a -source listing, or a list
// of URLs from r, and sends each volume on out as soon as it is full.  It
// closes out when the input is exhausted, or returns early if ctx is
// canceled.
func (pl *packPlanner) plan(ctx context.Context, r io.Reader, out chan<- *plannedVolume) error {
	defer close(out)
	pl.ctx, pl.out = ctx, out
	pl.maxMember = pl.opts.PartSize * int64(pl.opts.MaxPartID)
	pl.nextVol = max(1, pl.next)

	adopted := pl.adopted
	pl.adopted = nil
	if err := pl.startAdopted(adopted); err != nil {
		return err
	}

	var err error
	switch {
	case pl.opts.Source != "":
		// the listing is in strictly increasing key order within one
		// bucket, so no two objects share a name and the planner keeps
		// no set of the names it has seen
		err = pl.planBaseline()
	case pl.opts.urlInput():
		err = pl.planURLs(ctx, r)
	case pl.since != nil:
		for _, c := range pl.since.pack {
			if err = pl.place(c); err != nil {
				break
			}
		}
	default:
		err = pl.planPaths(r)
	}
	if err != nil {
		return err
	}
	if err := pl.emit(); err != nil {
		return err
	}
	return pl.finishAdopted()
}

// planPaths reads NUL-separated local paths.
func (pl *packPlanner) planPaths(r io.Reader) error {
	return eachPath(r, func(path string) error {
		c, _, ok := pl.named(path)
		if !ok {
			return nil
		}
		if reason, err := inspect(&c); reason != "" {
			pl.skip(c.path, c.name, c.key, reason, err)
			return nil
		}
		return pl.place(c)
	})
}

// named returns the local path as an input with its name and key.  ok is
// false for one not to be packed: kept if an earlier attempt packed it, and
// otherwise recorded as skipped.
func (pl *packPlanner) named(path string) (c candidate, kept, ok bool) {
	c.path = path
	name, err := memberName(path)
	if err != nil {
		// find . lists "." first, a directory with no name
		// of its own to give a member
		if fi, serr := os.Lstat(path); serr == nil && fi.IsDir() {
			pl.skip(path, "", "", packmanifest.SkipNotRegular, errors.New("a directory with no name of its own"))
		} else {
			pl.skip(path, "", "", packmanifest.SkipError, err)
		}
		return c, false, false
	}
	c.name = name
	if pl.kept[name] {
		return c, true, false
	}
	if c.key, err = memberLabel(name); err != nil {
		pl.skip(path, "", "", packmanifest.SkipError, err)
		return c, false, false
	}
	return c, false, !pl.duplicate(path, name, c.key)
}

// inspect looks up the local file c names and fills in the rest of c, or
// says why it is to be skipped.
func inspect(c *candidate) (reason string, err error) {
	failed := func(err error) (string, error) {
		if errors.Is(err, fs.ErrNotExist) {
			return packmanifest.SkipMissing, nil
		}
		return packmanifest.SkipError, err
	}
	if c.fi, err = os.Lstat(c.path); err != nil {
		return failed(err)
	}
	var ok bool
	if c.kind, ok = memberKind(c.fi.Mode()); !ok {
		return packmanifest.SkipNotRegular, nil
	}
	if c.kind == packmanifest.KindSymlink {
		if c.target, err = os.Readlink(c.path); err != nil {
			return failed(err)
		}
	}
	c.owner = ownerOf(c.fi)
	return "", nil
}

// duplicate reports, and records as skipped, an input whose name an earlier
// one had.
func (pl *packPlanner) duplicate(path, name, key string) bool {
	if pl.names == nil {
		pl.names = map[string]bool{}
	}
	if pl.names[name] {
		pl.skip(path, name, key, packmanifest.SkipDuplicate, nil)
		return true
	}
	pl.names[name] = true
	return false
}

// planURLs reads a list of s3:// URLs and looks each one up.
func (pl *packPlanner) planURLs(ctx context.Context, r io.Reader) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sep := byte(0)
	if pl.opts.InputFormat == "s3url-lines" {
		sep = '\n'
	}
	locs := make(chan s3src.Location)
	scanned := make(chan error, 1)
	go func() {
		defer close(locs)
		scanned <- s3src.ScanURLs(r, sep, func(l s3src.Location) error {
			select {
			case locs <- l:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		})
	}()

	for res := range s3src.HeadAll(ctx, pl.opts.src, locs, headConcurrency) {
		url := res.Loc.URL()
		name := s3src.Object{Bucket: res.Loc.Bucket, Key: res.Loc.Key}.Name()
		if res.Loc.Bucket == pl.opts.bucket && strings.HasPrefix(res.Loc.Key, pl.opts.RunPrefix) {
			pl.skip(url, "", "", packmanifest.SkipError, errors.New("it is inside -run-prefix, which this run writes"))
			continue
		}
		if res.Err != nil {
			key, _ := memberLabel(name)
			if errors.Is(res.Err, s3src.ErrMissing) {
				pl.skip(url, name, key, packmanifest.SkipMissing, nil)
			} else if ctx.Err() == nil {
				pl.skip(url, name, key, packmanifest.SkipError, res.Err)
			}
			continue
		}
		if f := pl.opts.srcFilter; f != nil && !f.MatchAttrs(res.Obj.Size, res.Obj.LastModified) {
			continue
		}
		if err := pl.addObject(res.Obj, true); err != nil {
			return err
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	return <-scanned
}

// addObject places one source object, or records why it is skipped.
func (pl *packPlanner) addObject(o s3src.Object, checkDuplicate bool) error {
	name, url := o.Name(), o.URL()
	if pl.kept[name] {
		return nil // an earlier attempt packed it
	}
	key, err := memberLabel(name)
	if err != nil {
		pl.skip(url, "", "", packmanifest.SkipError, err)
		return nil
	}
	if checkDuplicate && pl.duplicate(url, name, key) {
		return nil
	}
	if o.DirMarker() {
		pl.skip(url, name, key, packmanifest.SkipNotRegular, nil)
		return nil
	}
	return pl.place(candidate{path: url, name: name, key: key, fi: objectInfo{&o}, obj: &o})
}

// emit sends the current volume, if it has members or carries on an
// earlier attempt's upload.
func (pl *packPlanner) emit() error {
	if pl.cur == nil || (len(pl.cur.members) == 0 && pl.cur.adopt == nil) {
		return nil
	}
	select {
	case pl.out <- pl.cur:
	case <-pl.ctx.Done():
		return context.Cause(pl.ctx)
	}
	pl.cur = nil
	return nil
}

// newVolume starts the next volume: the next adopted upload that has room
// for more members, or else a new one.
func (pl *packPlanner) newVolume() {
	pl.namer = newTarNamer()
	if len(pl.adopted) > 0 {
		a := pl.adopted[0]
		pl.adopted = pl.adopted[1:]
		pl.cur = adoptedPlan(a)
		for _, name := range a.tarPaths() {
			pl.namer.reserve(name)
		}
		return
	}
	pl.cur = &plannedVolume{number: pl.nextVol, key: volumeKey(pl.opts.RunPrefix, pl.nextVol), size: tarTrailer}
	pl.nextVol++
}

// adoptedPlan is the volume that carries on a.
func adoptedPlan(a *adoptedVolume) *plannedVolume {
	return &plannedVolume{number: a.number, key: a.key, size: a.end + tarTrailer, adopt: a}
}

// startAdopted sends at once each adopted upload that has no room for
// another member, and keeps the rest for newVolume to fill.
func (pl *packPlanner) startAdopted(adopted []*adoptedVolume) error {
	for _, a := range adopted {
		if !a.closed && a.end+tarTrailer < pl.opts.VolumeSize {
			pl.adopted = append(pl.adopted, a)
			continue
		}
		pl.cur = adoptedPlan(a)
		if err := pl.emit(); err != nil {
			return err
		}
	}
	return nil
}

// finishAdopted sends the adopted uploads no input was planned into.
func (pl *packPlanner) finishAdopted() error {
	for _, a := range pl.adopted {
		pl.cur = adoptedPlan(a)
		if err := pl.emit(); err != nil {
			return err
		}
	}
	pl.adopted = nil
	return nil
}

// place assigns one input to a volume.
func (pl *packPlanner) place(c candidate) error {
	member := pl.uniqueKey(c.key, c.name)
	if pl.cur == nil {
		pl.newVolume()
	}

	// the tar name depends on the volume, so try the current one first
	// and re-plan in a fresh volume if it does not fit
	plan := func() (*plannedMember, int64, error) {
		tarName := pl.namer.Name
		if c.kind == packmanifest.KindDir {
			tarName = pl.namer.Dir
		}
		hdr := newMemberHeader(member, tarName(c.name), c.fi, c.owner, c.kind, c.target)
		hs, err := tarHeaderSize(hdr)
		if err != nil {
			return nil, 0, err
		}
		return &plannedMember{
			path:    c.path,
			name:    c.name,
			key:     member,
			kind:    c.kind,
			target:  c.target,
			owner:   c.owner,
			hdr:     hdr,
			hdrSize: hs,
			size:    hdr.Size,
			modTime: c.fi.ModTime(),
			obj:     c.obj,
		}, hs + padded(hdr.Size), nil
	}

	pm, tarSize, err := plan()
	if err != nil {
		pl.skip(c.path, c.name, c.key, packmanifest.SkipError, err)
		return nil
	}
	if tarSize+tarTrailer > pl.maxMember {
		pl.skip(c.path, c.name, c.key, packmanifest.SkipError, fmt.Errorf(
			"%s in the tar stream needs more than %d parts of %s",
			bytesize.Size(tarSize), pl.opts.MaxPartID, bytesize.Size(pl.opts.PartSize)))
		return nil
	}

	// roll over until a volume has room; a new volume always has, but
	// one that carries on an earlier attempt's upload may not
	for (len(pl.cur.members) > 0 || pl.cur.adopt != nil) && pl.cur.size+tarSize > pl.opts.VolumeSize {
		if err := pl.emit(); err != nil {
			return err
		}
		pl.newVolume()
		if pm, tarSize, err = plan(); err != nil {
			pl.skip(c.path, c.name, c.key, packmanifest.SkipError, err)
			return nil
		}
	}

	pl.cur.members = append(pl.cur.members, pm)
	pl.cur.size += tarSize
	pl.members++

	// a member that fills the volume on its own closes it
	if pl.cur.size >= pl.opts.VolumeSize {
		return pl.emit()
	}
	return nil
}

// builtVolume is the outcome of building and uploading one volume.
type builtVolume struct {
	plan    *plannedVolume
	members []packmanifest.MemberRecord

	// spill is a temporary file holding the members of a committed
	// volume as JSON lines, and spilled their count, once they have been
	// moved out of members so that a run of millions of members does not
	// hold every record in memory until its manifest is written
	spill   string
	spilled int

	// journal describes the volume's multi-part upload, with -journal
	journal *volumeJournal

	// adopted counts the leading members that an earlier
	// attempt began, in a volume that carries on its upload
	adopted int

	skipped []packmanifest.SkippedRecord
	failed  bool // a skip that must fail the run
	size    int64
	sha256  string
	object  objectID
	result  *UploadResults
	err     error
}

// volumeRecord is bv's record in a run manifest or journal.
func (bv *builtVolume) volumeRecord() packmanifest.VolumeRecord {
	return packmanifest.VolumeRecord{
		Type:              packmanifest.TypeVolume,
		Key:               bv.plan.key,
		Size:              bv.size,
		SHA256:            bv.sha256,
		Members:           bv.memberCount(),
		ChecksumAlgorithm: bv.object.algo,
		Checksum:          bv.object.checksum,
		ETag:              bv.object.etag,
	}
}

// memberCount is the number of members bv holds.
func (bv *builtVolume) memberCount() int { return len(bv.members) + bv.spilled }

// spillMembers moves bv's member records to a temporary file in dir.
func (bv *builtVolume) spillMembers(dir string) error {
	fh, err := os.CreateTemp(dir, "*.members.jsonl")
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(fh, 1<<20)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)
	for i := range bv.members {
		if err = enc.Encode(&bv.members[i]); err != nil {
			break
		}
	}
	if err == nil {
		err = bw.Flush()
	}
	if cerr := fh.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(fh.Name())
		return err
	}
	bv.spill, bv.spilled, bv.members = fh.Name(), len(bv.members), nil
	return nil
}

// writeMembers writes bv's member records to mw, from its spill file if it
// has one.
func (bv *builtVolume) writeMembers(mw *packmanifest.Writer) error {
	for i := range bv.members {
		if err := mw.Write(&bv.members[i]); err != nil {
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
	n := 0
	for sc.Scan() {
		if err := mw.WriteRaw(sc.Bytes()); err != nil {
			return err
		}
		n++
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if n != bv.spilled {
		return fmt.Errorf("%s holds %d member records, not %d", bv.spill, n, bv.spilled)
	}
	return nil
}

// buildVolume writes the tar stream for v to w, recording what it wrote.
// volHash, if not nil, receives every byte as well.  jr, if not nil, is
// given the builder's half of the record of each part boundary.
//
// A volume that carries on an earlier attempt's upload starts with the
// rest of whatever its last adopted part ended inside, w and volHash
// taking up from the end of that part.  The inputs the earlier attempt
// skipped are not carried over: like those of the volumes -resume keeps,
// they were planned again, to be packed or skipped afresh.
//
// Small members read from S3 are fetched ahead, several at once, by a
// prefetcher reading from src; the rest are read as they are written.
func buildVolume(ctx context.Context, src *objectSource, opts *Options, v *plannedVolume, w io.Writer,
	volHash hash.Hash, bv *builtVolume, jr *volumeJournal) error {

	cw := &volWriter{w: w, volHash: volHash, partSize: opts.PartSize}
	sentMembers := 0
	var boundaryErr error
	if jr != nil {
		cw.boundary = func(at int64) {
			if boundaryErr != nil {
				return
			}
			st, err := describeBoundary(cw, at, v, bv, sentMembers)
			if err != nil {
				boundaryErr = fmt.Errorf("describing the end of part %d: %w", at/opts.PartSize, err)
				return
			}
			sentMembers = len(bv.members)
			jr.boundary(st)
		}
	}

	if a := v.adopt; a != nil {
		bv.members = append(bv.members, a.members...)
		sentMembers = len(bv.members)
		cw.n = a.offset
		if err := finishStraddle(ctx, src, cw, v, bv); err != nil {
			return err
		}
		bv.adopted = len(bv.members)
		if a.closed {
			bv.size = cw.n
			return boundaryErr
		}
	}

	tw := tar.NewWriter(cw)

	pf := startPrefetch(ctx, src, v.members)
	defer pf.stop()

	for i, m := range v.members {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if boundaryErr != nil {
			return boundaryErr
		}

		var rec *packmanifest.MemberRecord
		var skip *packmanifest.SkippedRecord
		var err error
		switch {
		case m.obj != nil:
			rec, skip, err = writeObjectMember(ctx, src, pf, i, tw, cw, v, m)
		case m.kind != "":
			rec, skip, err = writeEntry(tw, cw, v, m)
		default:
			rec, skip, err = writeMember(tw, cw, v, m)
		}
		if err != nil {
			return err
		}
		if skip != nil {
			bv.skipped = append(bv.skipped, *skip)
			if skip.Reason == packmanifest.SkipError {
				bv.failed = true
				log.Printf("skipping %s: %s", m.path, skip.Detail)
			}
			continue
		}
		bv.members = append(bv.members, *rec)
	}

	cw.beginTrailer()
	if err := tw.Close(); err != nil {
		return err
	}
	bv.size = cw.n
	return boundaryErr
}

// finishStraddle writes the rest of what the last adopted part of v ended
// inside: the padding after a member, the rest of a member, or the rest of
// the trailer.  A member it finishes must not have changed since the
// earlier attempt began it; -resume checked, and it checks again.
func finishStraddle(ctx context.Context, src *objectSource, cw *volWriter, v *plannedVolume, bv *builtVolume) error {
	a := v.adopt
	sr := a.straddle
	if sr == nil {
		return cw.zeros(a.end - cw.n)
	}
	m := sr.Member
	what := m.Key
	dataStart := m.Offset
	cw.elem = &element{start: sr.HeaderStart, hdrSize: dataStart - sr.HeaderStart, size: m.Size, straddle: sr}

	if cw.n < dataStart {
		if int64(len(sr.Header)) != dataStart-sr.HeaderStart || cw.n < sr.HeaderStart {
			return fmt.Errorf("the journal does not hold the header of %s", what)
		}
		if _, err := cw.Write(sr.Header[cw.n-sr.HeaderStart:]); err != nil {
			return err
		}
	}

	h := sha256.New()
	if cw.n > dataStart {
		if err := unmarshalHash(h, sr.SHA256); err != nil {
			return fmt.Errorf("restoring the SHA-256 of %s: %w", what, err)
		}
	}
	from := cw.n - dataStart
	rest := m.Size - from
	cw.setData(h, dataStart, dataStart+m.Size)

	var read sourceRead
	switch {
	case m.Kind != "":
		// a directory or link has no data
	case sr.Object != nil:
		r, err := s3src.OpenAt(ctx, src.pool, *sr.Object, from)
		if err != nil {
			return fmt.Errorf("carrying on %s: %w", what, err)
		}
		defer r.Close()
		r.Logf = log.Printf
		n, err := io.Copy(cw, io.LimitReader(r, rest))
		if err != nil {
			return err
		}
		if n != rest {
			return fmt.Errorf("%s: read %d bytes, expected %d", what, n, rest)
		}
		var extra [1]byte
		if k, err := r.Read(extra[:]); k > 0 || err != io.EOF {
			if err == nil || err == io.EOF {
				err = fmt.Errorf("%s: more bytes than the %d listed", what, m.Size)
			}
			return err
		}
		read = readOf(r, sr.Object)
	default:
		p := string(sr.Path)
		mtime, err := time.Parse(time.RFC3339Nano, m.MTime)
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		fh, err := os.Open(p)
		if err != nil {
			return fmt.Errorf("carrying on %s: %w", p, err)
		}
		defer fh.Close()
		changed := func() error {
			fi, err := fh.Stat()
			if err != nil {
				return fmt.Errorf("%s: %w", p, err)
			}
			if !fi.Mode().IsRegular() || fi.Size() != m.Size || !fi.ModTime().Equal(mtime) {
				return fmt.Errorf("%s: the file has changed since the earlier attempt began packing it", p)
			}
			return nil
		}
		if err := changed(); err != nil {
			return err
		}
		if _, err := fh.Seek(from, io.SeekStart); err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		n, err := io.Copy(cw, io.LimitReader(fh, rest))
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		if n != rest {
			return fmt.Errorf("%s: read %d bytes, expected %d: the file shrank while it was being packed", p, n, rest)
		}
		var extra [1]byte
		if k, _ := fh.Read(extra[:]); k > 0 {
			return fmt.Errorf("%s: the file grew while it was being packed", p)
		}
		if err := changed(); err != nil {
			return err
		}
	}
	cw.endData()
	if err := cw.zeros(padded(dataStart+m.Size) - cw.n); err != nil {
		return err
	}

	m.SHA256 = hex.EncodeToString(h.Sum(nil))
	if sr.Object != nil {
		etag := sr.Object.ETag
		m.SourceETag = &etag
		m.VersionID = nil
		if read.version != "" {
			m.VersionID = &read.version
		}
		m.SourceChecksum = read.algo
	}
	bv.members = append(bv.members, m)
	return nil
}

// writeMember writes one member.  A member that cannot be opened or that has
// changed since planning is skipped before anything is written; a failure
// once its header is written fails the volume.
func writeMember(tw *tar.Writer, cw *volWriter, v *plannedVolume, m *plannedMember) (*packmanifest.MemberRecord, *packmanifest.SkippedRecord, error) {
	skip := func(reason string, err error) (*packmanifest.MemberRecord, *packmanifest.SkippedRecord, error) {
		rec := skippedRecord(m.path, m.name, m.key, reason, err)
		rec.Volume = v.key
		return nil, rec, nil
	}

	fh, err := os.Open(m.path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return skip(packmanifest.SkipMissing, nil)
		}
		return skip(packmanifest.SkipError, err)
	}
	defer fh.Close()

	fi, err := fh.Stat()
	if err != nil {
		return skip(packmanifest.SkipError, err)
	}
	if !fi.Mode().IsRegular() || fi.Size() != m.size || !fi.ModTime().Equal(m.modTime) {
		return skip(packmanifest.SkipChanged, nil)
	}

	cw.beginMember(m)
	if err := tw.WriteHeader(m.hdr); err != nil {
		return nil, nil, fmt.Errorf("%s: writing header: %w", m.path, err)
	}
	offset := cw.n
	h := sha256.New()
	if err := cw.beginData(h); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", m.path, err)
	}
	afterMemberHeader(m.path)

	n, err := io.Copy(tw, io.LimitReader(fh, m.size))
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", m.path, err)
	}
	if n != m.size {
		return nil, nil, fmt.Errorf("%s: read %d bytes, expected %d: the file shrank while it was being packed",
			m.path, n, m.size)
	}
	cw.endData()

	// the copy is only consistent if the file did not change during it
	var extra [1]byte
	if k, _ := fh.Read(extra[:]); k > 0 {
		return nil, nil, fmt.Errorf("%s: the file grew while it was being packed", m.path)
	}
	if after, err := fh.Stat(); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", m.path, err)
	} else if after.Size() != m.size || !after.ModTime().Equal(m.modTime) {
		return nil, nil, fmt.Errorf("%s: the file changed while it was being packed", m.path)
	}

	return newMemberRecord(v, m, offset, h.Sum(nil)), nil, nil
}

// emptySum is the SHA-256 of no bytes, which a member without data has.
var emptySum = sha256.New().Sum(nil)

// writeEntry writes a directory or symbolic link member, which is a header
// with no data.  One that is gone is skipped as missing, and one that is no
// longer the same kind of file, or a link whose target is not the one
// planned, as changed.  A directory's other metadata is written as planned:
// its mtime moves whenever an entry is added or removed, and a run is not
// a snapshot of the tree in any case.
func writeEntry(tw *tar.Writer, cw *volWriter, v *plannedVolume, m *plannedMember) (*packmanifest.MemberRecord, *packmanifest.SkippedRecord, error) {
	skip := func(reason string, err error) (*packmanifest.MemberRecord, *packmanifest.SkippedRecord, error) {
		rec := skippedRecord(m.path, m.name, m.key, reason, err)
		rec.Volume = v.key
		return nil, rec, nil
	}

	fi, err := os.Lstat(m.path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return skip(packmanifest.SkipMissing, nil)
		}
		return skip(packmanifest.SkipError, err)
	}
	if kind, _ := memberKind(fi.Mode()); kind != m.kind {
		return skip(packmanifest.SkipChanged, nil)
	}
	if m.kind == packmanifest.KindSymlink {
		target, err := os.Readlink(m.path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return skip(packmanifest.SkipMissing, nil)
		case err != nil:
			return skip(packmanifest.SkipError, err)
		case target != m.target:
			return skip(packmanifest.SkipChanged, nil)
		}
	}

	cw.beginMember(m)
	if err := tw.WriteHeader(m.hdr); err != nil {
		return nil, nil, fmt.Errorf("%s: writing header: %w", m.path, err)
	}
	if err := cw.beginData(nil); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", m.path, err)
	}
	return newMemberRecord(v, m, cw.n, emptySum), nil, nil
}

// newMemberRecord is the record of member m of v, written at offset, whose
// bytes have the SHA-256 sum.
func newMemberRecord(v *plannedVolume, m *plannedMember, offset int64, sum []byte) *packmanifest.MemberRecord {
	tarName := packmanifest.Printable(m.hdr.Name)
	rec := &packmanifest.MemberRecord{
		Type:       packmanifest.TypeMember,
		Key:        m.key,
		NameB64:    packmanifest.EncodeIfDiffers(m.name, m.key),
		MTime:      m.hdr.ModTime.Format(time.RFC3339Nano),
		Size:       m.size,
		SHA256:     hex.EncodeToString(sum),
		Volume:     v.key,
		Offset:     offset,
		TarName:    tarName,
		TarNameB64: packmanifest.EncodeIfDiffers(m.hdr.Name, tarName),
		Mode:       fmt.Sprintf("%04o", m.hdr.Mode),
		User:       m.owner.user,
		Group:      m.owner.group,

		StoredHeaders: m.stored,
	}
	if m.kind != "" {
		target := packmanifest.Printable(m.target)
		rec.Kind, rec.Target, rec.TargetB64 = m.kind, target, packmanifest.EncodeIfDiffers(m.target, target)
	}
	if m.owner.known {
		rec.UID, rec.GID = &m.owner.uid, &m.owner.gid
	}
	return rec
}

// commitVolume runs just before a volume is committed, once it has been
// built and every byte hashed.  It checks the size, records the volume's
// SHA-256 and what the server will report for it, and writes its journal
// record, so that a volume that becomes visible always has one.
func commitVolume(opts *Options, started time.Time, bv *builtVolume, hr *S3Hasher, volHash hash.Hash) error {
	if hr.Size() != bv.size {
		return fmt.Errorf("uploaded size %d does not match the %d bytes built", hr.Size(), bv.size)
	}
	if volHash != nil {
		bv.sha256 = hex.EncodeToString(volHash.Sum(nil))
	} else {
		bv.sha256 = hr.Sum().Hex()
	}
	bv.object = expectedObject(hr)
	if opts.Journal == "" {
		return nil
	}
	if err := writeRecord(opts, started, bv); err != nil {
		return fmt.Errorf("writing its record to -journal %s: %w", opts.Journal, err)
	}
	return nil
}

// skipReasons breaks the skipped count down by reason, as " (1 error, 2
// missing)", or "" when nothing was skipped.
func skipReasons(planner *packPlanner, built []*builtVolume) string {
	n := map[string]int{}
	for _, s := range planner.skipped {
		n[s.Reason]++
	}
	for _, bv := range built {
		for _, s := range bv.skipped {
			n[s.Reason]++
		}
	}
	return reasonCounts(n)
}

// reasonCounts renders skip counts by reason, as " (1 error, 2 missing)".
func reasonCounts(n map[string]int) string {
	var parts []string
	for _, r := range []string{packmanifest.SkipError, packmanifest.SkipChanged,
		packmanifest.SkipMissing, packmanifest.SkipNotRegular} {
		if n[r] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n[r], r))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}

// readTombstones parses the -tombstones file.
func readTombstones(path string) ([]packmanifest.TombstoneRecord, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer fh.Close()

	var out []packmanifest.TombstoneRecord
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	line := 0
	for sc.Scan() {
		line++
		if strings.TrimSpace(sc.Text()) == "" {
			continue
		}
		var t struct {
			Key     string `json:"key"`
			Deleted string `json:"deleted"`
		}
		if err := json.Unmarshal(sc.Bytes(), &t); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line, err)
		}
		if t.Key == "" {
			return nil, fmt.Errorf("%s line %d: missing key", path, line)
		}
		if _, err := time.Parse(time.RFC3339Nano, t.Deleted); err != nil {
			return nil, fmt.Errorf("%s line %d: deleted must be an RFC 3339 time: %w", path, line, err)
		}
		out = append(out, packmanifest.TombstoneRecord{Type: packmanifest.TypeTombstone, Key: t.Key, Deleted: t.Deleted})
	}
	return out, sc.Err()
}

// stopReaderOnCancel closes pr as soon as ctx is done, and returns a function
// that ends the watch.
//
// Without it an interrupt is not acted on until the part being spooled is
// finished: the uploader checks for cancellation only between parts, and
// buildVolume only between members, so a volume holding one large member
// leaves both blind for as long as a whole -part-size takes to read.  That
// silence is what prompts a second interrupt, which by design skips the
// aborts and leaves the multipart upload behind.  Closing the pipe ends the
// uploader's read at once.
func stopReaderOnCancel(ctx context.Context, pr *io.PipeReader) func() {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			pr.CloseWithError(context.Cause(ctx))
		case <-done:
		}
	}()
	return func() { close(done) }
}

// afterMemberHeader is called once a member's header has been written and
// before its data is copied.  Tests use it to change a file mid-copy.
var afterMemberHeader = func(path string) {}

// errPackStopped is the cause given to a volume abandoned because another
// volume failed.
var errPackStopped = errors.New("pack run stopped after an earlier failure")

// runPack executes pack mode and returns the exit status.
func runPack(ctx, abortCtx context.Context, opts *Options, stdin io.Reader, stdout io.Writer) int {
	started := time.Now().UTC()

	// pack keeps every name exactly, so there is nothing to opt into;
	// job files written for an earlier s3up may still pass it
	if opts.EncodeKey {
		log.Printf("-encode-key has no effect with -pack, which keeps every name exactly")
	}

	var tombstones []packmanifest.TombstoneRecord
	if opts.Tombstones != "" {
		var err error
		if tombstones, err = readTombstones(opts.Tombstones); err != nil {
			log.Printf("unable to read -tombstones: %s", err)
			return exitFailure
		}
	}

	// A run never writes into a prefix that already holds objects, unless
	// it is resuming an earlier attempt at itself.
	resume := &resumeState{}
	if opts.Resume {
		var err error
		if resume, err = loadResume(ctx, opts); err != nil {
			log.Printf("-resume: %s", err)
			return exitFailure
		}
		if m := resume.complete; m != nil {
			log.Printf("-resume: %s/%s already holds this run's manifest; nothing to do", opts.bucket, opts.RunPrefix)
			code, closing := completeLine(opts, m)
			log.Print(closing)
			return code
		}
		if len(resume.kept) > 0 {
			log.Printf("-resume: keeping %s from an earlier attempt at %s/%s",
				describeKept(resume), opts.bucket, opts.RunPrefix)
		}
		if len(resume.adopted) > 0 {
			log.Printf("-resume: carrying on %s an earlier attempt left unfinished",
				plural(len(resume.adopted), "volume upload"))
		}
		if len(resume.uncommitted) > 0 {
			log.Printf("-resume: ignoring %s in -journal %s, whose volumes were never committed: %s",
				plural(len(resume.uncommitted), "record"), opts.Journal, firstFew(resume.uncommitted))
		}
	} else {
		s3client := opts.s3.Get()
		list, err := s3client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:  aws.String(opts.bucket),
			Prefix:  aws.String(opts.RunPrefix),
			MaxKeys: aws.Int32(1),
		})
		opts.s3.Put(s3client)
		if err != nil {
			log.Printf("unable to check -run-prefix %s/%s: %s", opts.bucket, opts.RunPrefix, err)
			return exitFailure
		}
		if len(list.Contents) != 0 {
			log.Printf("-run-prefix %s/%s already holds objects (e.g. %s); each run needs a new prefix, "+
				"or -resume to carry on an earlier attempt at this run",
				opts.bucket, opts.RunPrefix, aws.ToString(list.Contents[0].Key))
			return exitFailure
		}
	}
	if opts.Journal != "" {
		if err := openJournal(opts.Journal, opts.Resume); err != nil {
			log.Print(err)
			return exitFailure
		}
	}

	// a patch reads its base run's manifest before packing anything, so
	// that a wrong -patches costs nothing
	if opts.Patches != "" {
		if err := linkPatch(ctx, opts); err != nil {
			log.Print(err)
			return exitFailure
		}
	}

	packCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	// A command after -- supplies the list of paths in place of standard
	// input.  It starts only now, once the prefix has been checked, and
	// the manifest is written only if it exits 0: a command that failed
	// may have listed only part of what it was meant to.  It is stopped
	// if the run fails, which also unblocks a planner waiting on it.
	var prod *producer
	if len(opts.producer) != 0 {
		var err error
		if prod, err = startProducer(ctx, opts.producer, stdin, log.Writer()); err != nil {
			log.Print(err)
			return exitFailure
		}
		defer prod.stop()
		go func() {
			<-packCtx.Done()
			prod.stop()
		}()
		stdin = struct{ io.Reader }{prod.out}
	}

	uploader := NewUploader(packCtx, opts)
	defer uploader.Close()

	if opts.fromS3() {
		what := "a list of s3:// URLs from standard input"
		if opts.Source != "" {
			what = opts.Source
		}
		log.Printf("reading %s from %s", what, opts.srcEndpoint)
	}

	// a member's key must be unique within its run, and a patch's
	// within the runs it belongs to
	keys := map[string]string{}
	for k, name := range resume.keys {
		keys[k] = name
	}
	for k, name := range opts.patchKeys {
		keys[k] = name
	}
	// a listing run decides what to pack before it packs anything, by
	// comparing the listing with the -since run's baseline
	var dec *decisions
	if opts.Source != "" {
		var err error
		if dec, err = prepareBaseline(packCtx, opts); err != nil {
			log.Print(err)
			return exitFailure
		}
		defer dec.remove()
		dec.logPlan(opts)
	}

	planner := &packPlanner{opts: opts, kept: resume.members, next: resume.next, adopted: resume.adopted, keys: keys, dec: dec}
	if opts.Since != "" && !opts.fromS3() {
		since, err := loadLocalSince(packCtx, opts)
		if err != nil {
			log.Printf("-since: %s", err)
			return exitFailure
		}
		since.keys(keys)
		if err := planner.planSince(packCtx, stdin, since); err != nil {
			log.Printf("-since: %s", err)
			return exitFailure
		}
		planner.since = since
	}
	volumes := make(chan *plannedVolume)
	planErr := make(chan error, 1)
	go func() { planErr <- planner.plan(packCtx, stdin, volumes) }()

	stdoutManifest := Manifest(opts.Manifest, stdout)
	var reportMu sync.Mutex
	report := func(res *UploadResults) {
		reportMu.Lock()
		defer reportMu.Unlock()
		obj, err := NewObjectReporting(res.State)
		if err != nil {
			log.Printf("error reporting %s/%s: %s", res.Bucket, res.Key, err)
			return
		}
		if err := stdoutManifest.Write(obj); err != nil {
			log.Printf("error writing manifest: %s", err)
		}
	}

	// build and upload volumes, at most ConcurrentObjects at a time
	slots := make(chan struct{}, opts.ConcurrentObjects)
	var built []*builtVolume
	var builtMu sync.Mutex
	var wg sync.WaitGroup

	for v := range volumes {
		select {
		case slots <- struct{}{}:
		case <-packCtx.Done():
		}
		if packCtx.Err() != nil {
			break
		}

		bv := &builtVolume{plan: v}
		builtMu.Lock()
		built = append(built, bv)
		builtMu.Unlock()

		wg.Add(1)
		go func(v *plannedVolume, bv *builtVolume) {
			defer wg.Done()
			defer func() { <-slots }()

			if opts.Verbose {
				log.Printf("building volume %s: %d members, %s planned",
					v.key, len(v.members), bytesize.Size(v.size))
			}

			// with -journal, the volume's multi-part upload is
			// described as it goes, so that a later attempt can
			// carry it on
			var jr *volumeJournal
			var progress UploadProgress
			var adopt *AdoptedUpload
			if opts.Journal != "" {
				jr = newVolumeJournal(opts, started, v.key)
				bv.journal = jr
				progress = jr
			}
			if a := v.adopt; a != nil {
				if err := jr.adopted(a); err != nil {
					bv.err = fmt.Errorf("carrying on the upload of %s: %w", v.key, err)
					log.Printf("volume %s failed: %s", v.key, bv.err)
					stop(errPackStopped)
					return
				}
				adopt = &AdoptedUpload{UploadID: a.uploadID, Hasher: a.hasher, ETags: a.etags}
				log.Printf("carrying on the upload of %s from byte %d, after the %s an earlier attempt sent",
					v.key, a.offset, plural(len(a.etags), "part"))
			}

			// the uploader computes the volume's SHA-256 when that
			// is the configured algorithm; otherwise compute it here
			volHash, err := restoreVolHash(opts, v.adopt, sha256.New)
			if err != nil {
				bv.err = err
				log.Printf("volume %s failed: %s", v.key, bv.err)
				stop(errPackStopped)
				return
			}

			// built is closed once the builder has finished, before
			// it closes the pipe, so the commit hook, which runs only
			// after the uploader has read to the end, never waits on
			// it for long
			pr, pw := io.Pipe()
			built := make(chan struct{})
			var buildErr error
			go func() {
				buildErr = buildVolume(packCtx, opts.objects, opts, v, pw, volHash, bv, jr)
				close(built)
				pw.CloseWithError(buildErr)
			}()

			commit := func(hr *S3Hasher) error {
				<-built
				if buildErr != nil {
					return buildErr
				}
				return commitVolume(opts, started, bv, hr, volHash)
			}
			uploaded := uploader.UploadVolume(packCtx, pr, opts.bucket, v.key, commit, progress, adopt)
			defer stopReaderOnCancel(packCtx, pr)()

			res := <-uploaded
			// if the upload stopped reading early, unblock the builder
			pr.CloseWithError(errPackStopped)
			<-built

			bv.result = res
			// the builder's own error is the root cause when it
			// failed first; when the upload failed first the pipe
			// above closed the builder with errPackStopped, and
			// that sentinel must not hide the upload's error,
			// which is the only account of why the run stopped
			switch {
			case packCtx.Err() != nil:
				// an interrupt, or an earlier volume's
				// failure: report that rather than the
				// closed pipe it works through
				bv.err = context.Cause(packCtx)
			case buildErr != nil && !errors.Is(buildErr, errPackStopped):
				bv.err = buildErr
			case res.Error != nil:
				bv.err = res.Error
			case buildErr != nil:
				bv.err = buildErr
			case res.State == nil || res.State.hr.Size() != bv.size:
				bv.err = fmt.Errorf("uploaded size does not match the %d bytes built", bv.size)
			}

			if bv.err != nil {
				if !errors.Is(bv.err, errPackStopped) && !errors.Is(bv.err, context.Canceled) {
					log.Printf("volume %s failed: %s", v.key, bv.err)
				}
				if jr != nil {
					jr.close()
				}
				stop(errPackStopped)
				return
			}
			if jr != nil {
				jr.remove()
			}

			report(res)

			if opts.Verbose {
				log.Printf("uploaded volume %s: %d members, %s",
					v.key, len(bv.members), bytesize.Size(bv.size))
			}
			if err := bv.spillMembers(opts.UseTempDir); err != nil {
				// the records stay in memory, which costs only memory
				log.Printf("unable to move the member records of %s to a temporary file: %s", v.key, err)
			}
		}(v, bv)
	}

	// drain the planner if the loop stopped early, then wait for it
	go func() {
		for range volumes {
		}
	}()
	wg.Wait()
	defer func() {
		for _, bv := range built {
			if bv.spill != "" {
				os.Remove(bv.spill)
			}
		}
	}()
	perr := <-planErr

	failed := packCtx.Err() != nil || ctx.Err() != nil
	if perr != nil && !errors.Is(perr, errPackStopped) && !errors.Is(perr, context.Canceled) {
		log.Printf("planning failed: %s", perr)
		failed = true
	}
	for _, bv := range built {
		if bv.err != nil {
			failed = true
		}
	}

	if failed {
		keepJournaled(uploader, built)
		abortPending(uploader, opts, abortCtx)
		stdoutManifest.End()
		if errors.Is(perr, nullist.ErrNoNUL) && !opts.Resume && len(built) == 0 {
			log.Printf("pack run %s/%s did not start, and stored nothing", opts.bucket, opts.RunPrefix)
		} else if opts.Journal != "" {
			log.Printf("pack run %s/%s is incomplete: no manifest was written; -resume with the same "+
				"-run-prefix and -journal keeps the volumes that finished, or delete everything under it "+
				"and empty the journal to start again", opts.bucket, opts.RunPrefix)
		} else {
			log.Printf("pack run %s/%s is incomplete: no manifest was written; delete everything under "+
				"it to start again (with -journal, -resume could have kept the volumes that finished)",
				opts.bucket, opts.RunPrefix)
		}
		return exitFailure
	}

	// every volume is uploaded and verified, but a list from a command
	// that failed may be missing paths it was meant to include
	if prod != nil {
		if err := prod.status(); err != nil {
			abortPending(uploader, opts, abortCtx)
			stdoutManifest.End()
			if opts.Journal != "" {
				log.Printf("pack run %s/%s is incomplete: %s, so its list of paths may be incomplete, "+
					"and no manifest was written; correct the command, for example to prune what it "+
					"cannot read, and -resume with the same -run-prefix and -journal to pack what the "+
					"list missed, keeping the volumes already uploaded",
					opts.bucket, opts.RunPrefix, err)
			} else {
				log.Printf("pack run %s/%s is incomplete: %s, so its list of paths may be incomplete, "+
					"and no manifest was written; correct the command, delete everything under the "+
					"prefix, and run again (with -journal, -resume could have kept the volumes already "+
					"uploaded)", opts.bucket, opts.RunPrefix, err)
			}
			return exitFailure
		}
	}

	// every volume is uploaded and verified: write the run manifest
	code, closing := writeRunManifest(ctx, uploader, opts, started, planner,
		append(resume.kept, built...), len(resume.kept), tombstones, report)
	abortPending(uploader, opts, abortCtx)
	// End the -manifest listing before the closing line: when standard
	// output and standard error share a file, as in a Slurm task's log,
	// the listing's last newline comes only with its closing bracket.
	if err := stdoutManifest.End(); err != nil {
		log.Printf("error writing manifest: %s", err)
		code = exitFailure
	}
	if closing != "" {
		log.Print(closing)
	}
	return code
}

// keepJournaled leaves on the server the multi-part uploads of the volumes
// that did not finish but whose parts the journal describes, for -resume
// to adopt, rather than aborting them with the rest.
func keepJournaled(uploader *Uploader, built []*builtVolume) {
	for _, bv := range built {
		if bv.journal == nil || bv.err == nil {
			continue
		}
		id, parts := bv.journal.recorded()
		if id == "" || parts == 0 || !uploader.Keep(id) {
			continue
		}
		log.Printf("leaving the unfinished upload of %s (UploadId %s) in place: the journal describes %s "+
			"of it, which -resume carries on from", bv.plan.key, id, plural(parts, "part"))
	}
}

// writeRunManifest uploads the run manifest and returns the exit status,
// and the line that says how the run ended for the caller to log once the
// -manifest listing is closed, or "" when it has logged a failure itself.
func writeRunManifest(ctx context.Context, uploader *Uploader, opts *Options, started time.Time,
	planner *packPlanner, built []*builtVolume, resumed int, tombstones []packmanifest.TombstoneRecord, report func(*UploadResults)) (int, string) {

	mw, err := packmanifest.NewWriter(opts.UseTempDir)
	if err != nil {
		log.Printf("unable to create manifest: %s", err)
		return exitFailure, ""
	}
	defer mw.Discard()

	run := packmanifest.RunRecord{
		Type:       packmanifest.TypeRun,
		Format:     packmanifest.FormatVersion,
		Bucket:     opts.bucket,
		Prefix:     opts.RunPrefix,
		Started:    started.Format(time.RFC3339Nano),
		Completed:  time.Now().UTC().Format(time.RFC3339Nano),
		VolumeSize: opts.VolumeSize,
		PartSize:   opts.PartSize,
		Volumes:    len(built),
		Skipped:    len(planner.skipped),
		Tombstones: len(tombstones),

		Patches:            opts.Patches,
		BaseManifestSHA256: opts.patchBaseSHA256,
		RunID:              opts.RunID,
		ResumedVolumes:     resumed,
		Source:             opts.sourceName(),
		SourceTagsRead:     opts.PreserveSourceTags,
	}
	if d := planner.dec; d != nil {
		res, err := writeBaseline(ctx, uploader, opts, started, d, built, resumed)
		if err != nil {
			log.Print(err)
			return exitFailure, ""
		}
		run.BaselineSHA256, run.DeletedSHA256 = res.baselineSHA256, res.deletedSHA256
		run.Baseline, run.Deleted = res.baseline, res.deleted
		run.Since, run.MaxBytes = opts.Since, opts.MaxBytes
		run.Deferred, run.DeferredBytes = d.deferred, d.deferredBytes
		if next := d.sel.next(); next != "" {
			run.Cursor, _ = memberLabel(next)
			run.CursorB64 = packmanifest.EncodeIfDiffers(next, run.Cursor)
		}
	}
	if s := planner.since; s != nil {
		res, err := writeLocalBaseline(ctx, uploader, opts, started, s, built)
		if err != nil {
			log.Print(err)
			return exitFailure, ""
		}
		run.BaselineSHA256, run.DeletedSHA256 = res.baselineSHA256, res.deletedSHA256
		run.Baseline, run.Deleted = res.baseline, res.deleted
		run.Since, run.SinceRuns = opts.Since, s.runs
	}
	failed := planner.failed
	for _, bv := range built {
		run.Members += bv.memberCount()
		run.Skipped += len(bv.skipped)
		failed = failed || bv.failed
	}

	write := func(rec any) bool {
		if err := mw.Write(rec); err != nil {
			log.Printf("unable to write manifest: %s", err)
			return false
		}
		return true
	}

	if !write(run) {
		return exitFailure, ""
	}
	for _, bv := range built {
		if err := bv.writeMembers(mw); err != nil {
			log.Printf("unable to write manifest: %s", err)
			return exitFailure, ""
		}
		for i := range bv.skipped {
			if !write(&bv.skipped[i]) {
				return exitFailure, ""
			}
		}
		if !write(bv.volumeRecord()) {
			return exitFailure, ""
		}
	}
	for i := range planner.skipped {
		if !write(&planner.skipped[i]) {
			return exitFailure, ""
		}
	}
	for i := range tombstones {
		if !write(&tombstones[i]) {
			return exitFailure, ""
		}
	}

	fh, err := mw.Finish()
	if err != nil {
		log.Printf("unable to write manifest: %s", err)
		return exitFailure, ""
	}

	key := opts.RunPrefix + packmanifest.FileName
	res := <-uploader.Upload(ctx, fh, opts.bucket, key)
	if res.Error != nil {
		log.Printf("unable to upload manifest %s/%s: %s", opts.bucket, key, res.Error)
		return exitFailure, ""
	}
	report(res)

	// Always say how the run ended.  Without -verbose a clean run would
	// otherwise end its log with the volume reports and nothing after
	// them, which a reader, or s3up-slurm status, cannot tell from a task
	// that was killed partway through printing them.
	counts := fmt.Sprintf("%d volumes, %d members, %d skipped%s, %d tombstones%s",
		run.Volumes, run.Members, run.Skipped, skipReasons(planner, built), run.Tombstones, baselineCounts(&run))
	if failed {
		closing := fmt.Sprintf("pack run %s/%s is complete, but some inputs could not be read: %s; "+
			"see the skipped records in its manifest", opts.bucket, opts.RunPrefix, counts)
		// A caller that will patch the run later asks for success here,
		// so that what depends on the run, such as a verify, goes ahead.
		if opts.SkippedOK {
			return exitOK, closing
		}
		return exitFailure, closing
	}
	return exitOK, fmt.Sprintf("pack run %s/%s complete: %s", opts.bucket, opts.RunPrefix, counts)
}
