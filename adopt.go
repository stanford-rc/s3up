package main

// Adopting the multi-part upload of a volume an earlier attempt left
// unfinished.
//
// With -journal, each volume's multi-part upload is described in the
// journal as it goes, in vol_NNNNNN.tar.upload.jsonl: a line naming the
// upload once the server has made it, then a line for each whole part,
// written once the part has been hashed and before it is sent.  A part's
// line holds everything a later attempt needs to carry the upload on from
// the end of that part without reading any of it back: the state of every
// hash at that byte (see hash_state.go), the records of the members
// written by then, and what the boundary falls inside (see
// pack_boundary.go).
//
// A run that fails or is interrupted leaves such an upload in place,
// rather than aborting it, once at least one of its parts is described.
// -resume asks the server which parts it holds (ListParts) and adopts the
// longest run of parts from part 1 on that the server holds, with the
// checksums the journal records, and whose last boundary it can carry on
// from: when that boundary falls inside a member, the member must be
// unchanged.  It finishes that member, then fills the rest of the volume
// as any other, sending the parts after the adopted ones.  An upload it
// cannot adopt any of is aborted, and its members are packed anew.
//
// The upload file is the run's scratch, not a record: it is removed once
// its volume is committed, or once -resume has aborted its upload.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// uploadSuffix is appended to a volume's base name to name the journal
// file that describes its multi-part upload.
const uploadSuffix = ".upload.jsonl"

var uploadNameRe = regexp.MustCompile(`^vol_([0-9]+)\.tar` + regexp.QuoteMeta(uploadSuffix) + `$`)

const (
	typeUpload = "upload"
	typePart   = "part"
)

// uploadRecord is the first line of an upload file.
type uploadRecord struct {
	Type              string `json:"type"`
	Format            int    `json:"format"`
	RunID             string `json:"run_id"`
	Bucket            string `json:"bucket"`
	Prefix            string `json:"prefix"`
	Source            string `json:"source,omitempty"`
	SourceTagsRead    bool   `json:"source_tags_read,omitempty"`
	Since             string `json:"since,omitempty"`
	MaxBytes          int64  `json:"max_bytes,omitempty"`
	Key               string `json:"key"`
	UploadID          string `json:"upload_id"`
	PartSize          int64  `json:"part_size"`
	ChecksumAlgorithm string `json:"checksum_algorithm"`
	Started           string `json:"started"`
}

// partRecord describes the stream up to the end of one whole part.
type partRecord struct {
	Type   string `json:"type"`
	Part   int32  `json:"part"`
	Offset int64  `json:"offset"`

	// the part's checksum, in base64, and its MD5, in hex, as the
	// server reports them for the part
	Checksum string `json:"checksum"`
	MD5      string `json:"md5"`

	Hasher *hasherState `json:"hasher"`
	Volume []byte       `json:"volume_sha256_state,omitempty"`

	Members []packmanifest.MemberRecord `json:"members,omitempty"`

	End      int64           `json:"end"`
	Closed   bool            `json:"closed,omitempty"`
	Straddle *straddleRecord `json:"straddle,omitempty"`
}

// uploadFiles lists the upload files in dir by volume number.  A directory
// that does not exist holds none.
func uploadFiles(dir string) (map[int]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return map[int]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[int]string{}
	for _, e := range entries {
		if m := uploadNameRe.FindStringSubmatch(e.Name()); m != nil && e.Type().IsRegular() {
			n, _ := strconv.Atoi(m[1])
			out[n] = filepath.Join(dir, e.Name())
		}
	}
	return out, nil
}

// volumeJournal writes one volume's upload file.  The builder and the
// uploader each give it half of every part record, in either order, and
// it writes each record once it has both halves and every record before
// it, so that the records always describe parts 1 to k with no gap.
type volumeJournal struct {
	opts    *Options
	started time.Time
	key     string
	file    string

	mu       sync.Mutex
	fh       *os.File
	uploadID string
	builder  map[int32]*boundaryState
	hashed   map[int32]*partRecord
	next     int32 // the next part to record
	err      error
}

func newVolumeJournal(opts *Options, started time.Time, key string) *volumeJournal {
	return &volumeJournal{
		opts:    opts,
		started: started,
		key:     key,
		file:    filepath.Join(opts.Journal, path.Base(key)+uploadSuffix),
		builder: map[int32]*boundaryState{},
		hashed:  map[int32]*partRecord{},
		next:    1,
	}
}

// adopted sets jr up to carry on the upload file of a, whose first parts
// are adopted, dropping the lines for any parts after them.
func (jr *volumeJournal) adopted(a *adoptedVolume) error {
	jr.mu.Lock()
	defer jr.mu.Unlock()
	fh, err := os.CreateTemp(jr.opts.Journal, "*.upload.tmp")
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			fh.Close()
			os.Remove(fh.Name())
		}
	}()
	for _, line := range a.lines {
		if _, err := fh.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	if err := fh.Sync(); err != nil {
		return err
	}
	if err := os.Rename(fh.Name(), jr.file); err != nil {
		return err
	}
	ok = true
	syncDir(jr.opts.Journal)
	jr.fh, jr.uploadID, jr.next = fh, a.uploadID, int32(len(a.etags))+1
	return nil
}

// Started writes the line naming the upload, replacing any upload file
// an earlier attempt left for a volume of the same number.
func (jr *volumeJournal) Started(uploadID string) error {
	jr.mu.Lock()
	defer jr.mu.Unlock()
	fh, err := os.Create(jr.file)
	if err != nil {
		return jr.fail(err)
	}
	jr.fh, jr.uploadID = fh, uploadID
	rec := uploadRecord{
		Type:              typeUpload,
		Format:            packmanifest.FormatVersion,
		RunID:             jr.opts.RunID,
		Bucket:            jr.opts.bucket,
		Prefix:            jr.opts.RunPrefix,
		Source:            jr.opts.sourceName(),
		SourceTagsRead:    jr.opts.PreserveSourceTags,
		Since:             jr.opts.Since,
		MaxBytes:          jr.opts.MaxBytes,
		Key:               jr.key,
		UploadID:          uploadID,
		PartSize:          jr.opts.PartSize,
		ChecksumAlgorithm: jr.opts.ChecksumAlgorithm.String(),
		Started:           jr.started.Format(time.RFC3339Nano),
	}
	if err := jr.writeLine(rec); err != nil {
		return jr.fail(err)
	}
	syncDir(jr.opts.Journal)
	return jr.flush()
}

// PartHashed takes the uploader's half of part's record.
func (jr *volumeJournal) PartHashed(part int32, hr *S3Hasher) error {
	st, err := hr.snapshot()
	if err != nil {
		return fmt.Errorf("saving the hashes of part %d: %w", part, err)
	}
	jr.mu.Lock()
	defer jr.mu.Unlock()
	jr.hashed[part] = &partRecord{
		Checksum: hr.SumPart(part).Base64(),
		MD5:      hr.MD5SumPart(part).Hex(),
		Hasher:   st,
	}
	return jr.flush()
}

// boundary takes the builder's half of a part's record.
func (jr *volumeJournal) boundary(st *boundaryState) {
	jr.mu.Lock()
	defer jr.mu.Unlock()
	jr.builder[st.part] = st
	jr.flush()
}

// flush writes every record it has both halves of, in order.  A failure
// stops the journal, and is returned to the uploader, whose next part it
// stops.
func (jr *volumeJournal) flush() error {
	if jr.err != nil {
		return jr.err
	}
	for jr.fh != nil {
		b, h := jr.builder[jr.next], jr.hashed[jr.next]
		if b == nil || h == nil {
			return nil
		}
		if b.offset != int64(jr.next)*jr.opts.PartSize {
			return jr.fail(fmt.Errorf("part %d ends at byte %d of the tar stream, not %d",
				jr.next, b.offset, int64(jr.next)*jr.opts.PartSize))
		}
		h.Type, h.Part, h.Offset = typePart, jr.next, b.offset
		h.Volume, h.Members = b.volHash, b.members
		h.End, h.Closed, h.Straddle = b.end, b.closed, b.straddle
		if err := jr.writeLine(h); err != nil {
			return jr.fail(err)
		}
		delete(jr.builder, jr.next)
		delete(jr.hashed, jr.next)
		jr.next++
	}
	return nil
}

// writeLine appends rec to the upload file, durably.
func (jr *volumeJournal) writeLine(rec any) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := jr.fh.Write(append(line, '\n')); err != nil {
		return err
	}
	return jr.fh.Sync()
}

func (jr *volumeJournal) fail(err error) error {
	jr.err = fmt.Errorf("writing to -journal %s: %w", jr.file, err)
	return jr.err
}

// recorded is the ID of the upload and the number of its parts the journal
// describes, which a later attempt could adopt.
func (jr *volumeJournal) recorded() (string, int) {
	jr.mu.Lock()
	defer jr.mu.Unlock()
	return jr.uploadID, int(jr.next) - 1
}

// close closes the upload file, leaving it for a later attempt.
func (jr *volumeJournal) close() {
	jr.mu.Lock()
	defer jr.mu.Unlock()
	if jr.fh != nil {
		jr.fh.Close()
		jr.fh = nil
	}
}

// remove closes and removes the upload file, once its volume is committed.
func (jr *volumeJournal) remove() {
	jr.close()
	if err := os.Remove(jr.file); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Printf("unable to remove %s: %s", jr.file, err)
	}
}

// syncDir makes the entries of dir durable; Windows cannot sync one.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}

// adoptedVolume is a volume whose upload an earlier attempt left
// unfinished, and that this attempt carries on.
type adoptedVolume struct {
	number   int
	key      string
	uploadID string
	file     string

	// etags are those of the adopted parts, 1 to k, and hasher holds
	// exactly them
	etags  []string
	hasher *S3Hasher
	// volHash is the volume's SHA-256 so far, when the checksum
	// algorithm is not SHA-256 itself
	volHash []byte

	// the stream up to offset: its members, what the last boundary falls
	// in and where that ends
	members  []packmanifest.MemberRecord
	offset   int64
	end      int64
	closed   bool
	straddle *straddleRecord

	// lines are those of the upload file up to part k's
	lines [][]byte
}

// names are the member names a holds, finished or not.
func (a *adoptedVolume) names() []string {
	var out []string
	for _, m := range a.members {
		out = append(out, m.Name())
	}
	if a.straddle != nil {
		out = append(out, a.straddle.Member.Name())
	}
	return out
}

// keyNames maps the member keys a holds to their names.
func (a *adoptedVolume) keyNames() map[string]string {
	out := map[string]string{}
	for _, m := range a.members {
		out[m.Key] = m.Name()
	}
	if a.straddle != nil {
		out[a.straddle.Member.Key] = a.straddle.Member.Name()
	}
	return out
}

// tarPaths are the tar names a holds, finished or not.
func (a *adoptedVolume) tarPaths() []string {
	var out []string
	for _, m := range a.members {
		out = append(out, m.TarPath())
	}
	if a.straddle != nil {
		out = append(out, a.straddle.Member.TarPath())
	}
	return out
}

// uploadFile is an upload file as read back.
type uploadFile struct {
	upload uploadRecord
	parts  []*partRecord
	lines  [][]byte
}

// readUploadFile reads an upload file.  The parts are read up to the first
// line that is not the next part's record: a line cut short by a crash
// ends it, and so does anything else that does not follow.
func readUploadFile(file string) (*uploadFile, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64<<10), 1<<30)
	uf := &uploadFile{}
	if !sc.Scan() {
		return nil, errors.New("it is empty")
	}
	if err := json.Unmarshal(sc.Bytes(), &uf.upload); err != nil || uf.upload.Type != typeUpload {
		return nil, errors.New("its first line does not name an upload")
	}
	uf.lines = append(uf.lines, bytes.Clone(sc.Bytes()))
	for sc.Scan() {
		var pr partRecord
		if err := json.Unmarshal(sc.Bytes(), &pr); err != nil || pr.Type != typePart ||
			pr.Part != int32(len(uf.parts)+1) || pr.Hasher == nil {
			break
		}
		uf.parts = append(uf.parts, &pr)
		uf.lines = append(uf.lines, bytes.Clone(sc.Bytes()))
	}
	return uf, nil
}

// checkUploadRecord checks that an upload file is of volKey of this run.
func checkUploadRecord(u *uploadRecord, opts *Options, volKey string) error {
	switch {
	case u.RunID != opts.RunID:
		return fmt.Errorf("it belongs to -run-id %q, not %q; -resume carries on only an earlier attempt at the same run",
			u.RunID, opts.RunID)
	case u.Bucket != opts.bucket || u.Prefix != opts.RunPrefix:
		return fmt.Errorf("it was written for %s/%s, not %s/%s", u.Bucket, u.Prefix, opts.bucket, opts.RunPrefix)
	case u.Source != opts.sourceName():
		return fmt.Errorf("it was written by a run reading from %s, not %s", describeSource(u.Source), describeSource(opts.sourceName()))
	case u.SourceTagsRead != opts.PreserveSourceTags:
		return errTagsDiffer(u.SourceTagsRead)
	case u.Since != opts.Since:
		return fmt.Errorf("it was written by a run -since %q, not %q", u.Since, opts.Since)
	case u.MaxBytes != opts.MaxBytes:
		return fmt.Errorf("it was written by a run with -max-bytes %d, not %d", u.MaxBytes, opts.MaxBytes)
	case u.Key != volKey:
		return fmt.Errorf("it describes %s, not %s", u.Key, volKey)
	case u.UploadID == "":
		return errors.New("it names no upload")
	}
	return nil
}

// serverPart is what ListParts reports of one part.
type serverPart struct {
	etag     string
	size     int64
	checksum string
}

// listParts lists the parts the server holds of an upload, or returns nil
// if the server no longer has the upload.
func listParts(ctx context.Context, c *s3.Client, algo *ChecksumAlgorithm, bucket, key, uploadID string) (map[int32]serverPart, error) {
	out := map[int32]serverPart{}
	in := &s3.ListPartsInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID)}
	for {
		page, err := c.ListParts(ctx, in)
		if err != nil {
			if s3src.StatusOf(err) == 404 {
				return nil, nil
			}
			return nil, err
		}
		for _, p := range page.Parts {
			out[aws.ToInt32(p.PartNumber)] = serverPart{
				etag: aws.ToString(p.ETag),
				size: aws.ToInt64(p.Size),
				checksum: checksumValue(algo, p.ChecksumCRC32, p.ChecksumCRC32C, p.ChecksumSHA1,
					p.ChecksumSHA256, p.ChecksumCRC64NVME),
			}
		}
		if !aws.ToBool(page.IsTruncated) || page.NextPartNumberMarker == nil {
			return out, nil
		}
		in.PartNumberMarker = page.NextPartNumberMarker
	}
}

// partMatches reports whether the server's part is the one pr records:
// a whole part, with the recorded checksum if the server reports one, and
// the recorded MD5 as its ETag otherwise.
func partMatches(sp serverPart, pr *partRecord, partSize int64) bool {
	if sp.size != partSize {
		return false
	}
	if sp.checksum != "" {
		g, err1 := base64.StdEncoding.DecodeString(sp.checksum)
		w, err2 := base64.StdEncoding.DecodeString(pr.Checksum)
		return err1 == nil && err2 == nil && bytes.Equal(g, w)
	}
	return pr.MD5 != "" && trimETag(sp.etag) == pr.MD5
}

func trimETag(etag string) string {
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		return etag[1 : len(etag)-1]
	}
	return etag
}

// unchanged reports whether the member a boundary falls inside is still
// the one the earlier attempt was writing, so that the rest of it can be
// written to follow the part of it already sent.
func unchanged(ctx context.Context, opts *Options, sr *straddleRecord) error {
	m := sr.Member
	if sr.Object != nil {
		o, err := s3src.Head(ctx, opts.src, s3src.Location{Bucket: sr.Object.Bucket, Key: sr.Object.Key})
		if err != nil {
			return err
		}
		if o.ETag != sr.Object.ETag || o.Size != sr.Object.Size {
			return fmt.Errorf("%s has changed", sr.Object.URL())
		}
		return nil
	}
	p := string(sr.Path)
	fi, err := os.Lstat(p)
	if err != nil {
		return err
	}
	kind, _ := memberKind(fi.Mode())
	if kind != m.Kind {
		return fmt.Errorf("%s is no longer the same kind of file", p)
	}
	switch kind {
	case packmanifest.KindSymlink:
		target, err := os.Readlink(p)
		if err != nil {
			return err
		}
		if target != m.LinkTarget() {
			return fmt.Errorf("%s now points somewhere else", p)
		}
	case "":
		mtime, err := time.Parse(time.RFC3339Nano, m.MTime)
		if err != nil {
			return err
		}
		if fi.Size() != m.Size || !fi.ModTime().Equal(mtime) {
			return fmt.Errorf("%s has changed", p)
		}
	}
	return nil
}

// loadAdoptions reads the upload files in the journal, and returns the
// volumes this attempt can carry on.  It skips the volumes in committed,
// which an earlier attempt finished, and aborts the uploads it can adopt
// none of.
func loadAdoptions(ctx context.Context, opts *Options, c *s3.Client, committed map[int]bool) ([]*adoptedVolume, error) {
	files, err := uploadFiles(opts.Journal)
	if err != nil {
		return nil, fmt.Errorf("-journal: %w", err)
	}
	var numbers []int
	for n := range files {
		numbers = append(numbers, n)
	}
	sort.Ints(numbers)

	var out []*adoptedVolume
	for _, n := range numbers {
		file := files[n]
		if committed[n] {
			// the volume was finished, so the upload is gone
			os.Remove(file)
			continue
		}
		volKey := volumeKey(opts.RunPrefix, n)
		uf, err := readUploadFile(file)
		if err == nil {
			err = checkUploadRecord(&uf.upload, opts, volKey)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		a, why, err := adoptUpload(ctx, opts, c, n, volKey, file, uf)
		if err != nil {
			return nil, fmt.Errorf("checking the upload %s describes: %w", file, err)
		}
		if a != nil {
			out = append(out, a)
			continue
		}
		abandonUpload(ctx, opts, c, volKey, uf.upload.UploadID, file, why)
	}
	return out, nil
}

// adoptUpload works out how much of the upload uf describes can be
// adopted.  It returns nil, and why, when none of it can.
func adoptUpload(ctx context.Context, opts *Options, c *s3.Client, n int, volKey, file string, uf *uploadFile) (*adoptedVolume, string, error) {
	u := &uf.upload
	switch {
	case u.PartSize != opts.PartSize:
		return nil, fmt.Sprintf("it was sent in parts of %d bytes, not %d", u.PartSize, opts.PartSize), nil
	case u.ChecksumAlgorithm != opts.ChecksumAlgorithm.String():
		return nil, fmt.Sprintf("it was sent with %s checksums, not %s", u.ChecksumAlgorithm, opts.ChecksumAlgorithm), nil
	case len(uf.parts) == 0:
		return nil, "the journal describes none of its parts", nil
	}
	held, err := listParts(ctx, c, opts.ChecksumAlgorithm, opts.bucket, volKey, u.UploadID)
	if err != nil {
		return nil, "", err
	}
	if held == nil {
		return nil, "the server no longer has it", nil
	}

	k := 0
	for k < len(uf.parts) {
		sp, ok := held[int32(k+1)]
		if !ok || !partMatches(sp, uf.parts[k], opts.PartSize) {
			break
		}
		k++
	}
	if k == 0 {
		return nil, "the server holds none of the parts the journal describes", nil
	}
	for ; k > 0; k-- {
		sr := uf.parts[k-1].Straddle
		if sr == nil {
			break
		}
		err := unchanged(ctx, opts, sr)
		if err == nil {
			break
		}
		log.Printf("-resume: part %d of %s ends inside %s, which cannot be carried on: %s",
			k, volKey, sr.Member.Key, err)
	}
	if k == 0 {
		return nil, "every part ends inside a member that has changed", nil
	}

	last := uf.parts[k-1]
	if opts.ChecksumAlgorithm != ChecksumAlgorithmSHA256 && last.Volume == nil {
		return nil, "the journal does not hold the volume's SHA-256", nil
	}
	states := make([]*hasherState, k)
	a := &adoptedVolume{
		number:   n,
		key:      volKey,
		uploadID: u.UploadID,
		file:     file,
		volHash:  last.Volume,
		offset:   last.Offset,
		end:      last.End,
		closed:   last.Closed,
		straddle: last.Straddle,
		lines:    uf.lines[:k+1],
	}
	for i := 0; i < k; i++ {
		pr := uf.parts[i]
		states[i] = pr.Hasher
		a.etags = append(a.etags, held[int32(i+1)].etag)
		a.members = append(a.members, pr.Members...)
	}
	if a.hasher, err = restoreS3Hasher(opts.ChecksumAlgorithm, opts.PartSize, states); err != nil {
		return nil, "", err
	}
	if a.offset != int64(k)*opts.PartSize || a.end < a.offset {
		return nil, "", fmt.Errorf("part %d records the stream at byte %d, ending at %d", k, a.offset, a.end)
	}
	return a, "", nil
}

// abandonUpload aborts an upload -resume cannot adopt, and removes the
// file that describes it.
func abandonUpload(ctx context.Context, opts *Options, c *s3.Client, volKey, uploadID, file, why string) {
	log.Printf("-resume: aborting the unfinished upload of %s (UploadId %s), which cannot be carried on: %s; "+
		"its members are packed anew", volKey, uploadID, why)
	abortCtx := context.WithoutCancel(ctx)
	if opts.AbortUploadTimeout > 0 {
		var cancel context.CancelFunc
		abortCtx, cancel = context.WithTimeout(abortCtx, opts.AbortUploadTimeout)
		defer cancel()
	}
	_, err := c.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(opts.bucket),
		Key:      aws.String(volKey),
		UploadId: aws.String(uploadID),
	})
	if err != nil && s3src.StatusOf(err) != 404 {
		log.Printf("-resume: unable to abort the upload of %s (UploadId %s): %s; it stays until the server expires it",
			volKey, uploadID, err)
	}
	if err := os.Remove(file); err != nil {
		log.Printf("-resume: unable to remove %s: %s", file, err)
	}
}

// restoreVolHash returns the volume's SHA-256 as a adopted it, or nil when
// the uploader computes it.
func restoreVolHash(opts *Options, a *adoptedVolume, fresh func() hash.Hash) (hash.Hash, error) {
	if opts.ChecksumAlgorithm == ChecksumAlgorithmSHA256 {
		return nil, nil
	}
	h := fresh()
	if a == nil {
		return h, nil
	}
	if err := unmarshalHash(h, a.volHash); err != nil {
		return nil, fmt.Errorf("restoring the SHA-256 of %s: %w", a.key, err)
	}
	return h, nil
}
