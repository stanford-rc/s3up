package main

// Resuming a pack run.
//
// With -journal DIR, each volume's record is written to DIR just before the
// request that makes the volume visible (CompleteMultipartUpload, or the
// PutObject of a volume that fits in one part): a manifest of that one
// volume, vol_NNNNNN.tar.jsonl.gz, naming the run by -run-id and listing the
// volume's members with their offsets and SHA-256, and what the server
// will report for the object once it is committed.  Everything in it is
// known by then, since the whole tar has been built and hashed.  So a
// volume that is visible always has a record; a record whose volume is not
// visible is of an attempt that died before its commit.
//
// A run that dies leaves its committed volumes, their records, and no run
// manifest.  -pack -resume in the same -run-prefix with the same -journal
// keeps each volume whose record names this run and matches the object
// the server holds, packs the inputs none of them holds into volumes
// numbered after them, and writes the run manifest over the lot, so the
// finished run looks like any other.
//
// -resume refuses what it cannot account for: a volume with no record, a
// record that does not match its volume, a record naming another run, or
// any other object under the prefix.  It deletes no object and no record.
//
// A volume whose upload was under way when the attempt died is not lost
// either: the journal describes its multi-part upload part by part, and
// -resume carries the upload on from the last part it can, rather than
// packing the volume again from its start; see adopt.go.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
)

var volumeNameRe = regexp.MustCompile(`^vol_([0-9]+)\.tar$`)
var journalNameRe = regexp.MustCompile(`^vol_([0-9]+)\.tar` + regexp.QuoteMeta(packmanifest.JournalSuffix) + `$`)

// resumeState is what -resume found under the run prefix and in the journal.
type resumeState struct {
	// kept are the volumes of earlier attempts, in volume order
	kept []*builtVolume
	// members are the names the kept volumes hold, and keys their keys
	// with the names they are for
	members map[string]bool
	keys    map[string]string
	// next is the number of the first new volume
	next int
	// complete is set when the prefix already holds this run's manifest
	complete *packmanifest.Manifest
	// uncommitted names the records whose volume never became visible
	uncommitted []string
	// adopted are the unfinished uploads this attempt carries on
	adopted []*adoptedVolume
}

// listPrefix lists every object under prefix, with its size.
func listPrefix(ctx context.Context, c *s3.Client, bucket, prefix string) (map[string]int64, error) {
	out := map[string]int64{}
	in := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	for {
		page, err := c.ListObjectsV2(ctx, in)
		if err != nil {
			return nil, err
		}
		for _, o := range page.Contents {
			out[aws.ToString(o.Key)] = aws.ToInt64(o.Size)
		}
		if !aws.ToBool(page.IsTruncated) || page.NextContinuationToken == nil {
			return out, nil
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

// firstFew renders up to five names, and how many more there are.
func firstFew(names []string) string {
	sort.Strings(names)
	if len(names) <= 5 {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:5], ", "), len(names)-5)
}

// journalRecords lists the volume records in dir by volume number.  A
// directory that does not exist holds none.
func journalRecords(dir string) (map[int]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return map[int]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[int]string{}
	for _, e := range entries {
		if m := journalNameRe.FindStringSubmatch(e.Name()); m != nil && e.Type().IsRegular() {
			n, _ := strconv.Atoi(m[1])
			out[n] = filepath.Join(dir, e.Name())
		}
	}
	return out, nil
}

// openJournal makes sure dir exists, and for a run that is not resuming,
// that it holds no records of an earlier attempt.
func openJournal(dir string, resuming bool) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("-journal: %w", err)
	}
	if resuming {
		return nil
	}
	recs, err := journalRecords(dir)
	if err != nil {
		return fmt.Errorf("-journal: %w", err)
	}
	uploads, err := uploadFiles(dir)
	if err != nil {
		return fmt.Errorf("-journal: %w", err)
	}
	if len(recs) > 0 || len(uploads) > 0 {
		var names []string
		for _, p := range recs {
			names = append(names, filepath.Base(p))
		}
		for _, p := range uploads {
			names = append(names, filepath.Base(p))
		}
		return fmt.Errorf("-journal %s already holds records of an earlier attempt: %s; "+
			"-resume carries that attempt on, or empty the directory to start again", dir, firstFew(names))
	}
	return nil
}

// readRecord reads one journal record.
func readRecord(file string) (*packmanifest.Manifest, error) {
	fh, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	return packmanifest.Read(fh)
}

// loadResume reads what earlier attempts at this run left under its prefix
// and in its journal, and refuses anything it cannot account for.
func loadResume(ctx context.Context, opts *Options) (*resumeState, error) {
	c := opts.s3.Get()
	defer opts.s3.Put(c)

	objects, err := listPrefix(ctx, c, opts.bucket, opts.RunPrefix)
	if err != nil {
		return nil, fmt.Errorf("listing %s/%s: %w", opts.bucket, opts.RunPrefix, err)
	}
	where := opts.bucket + "/" + opts.RunPrefix

	if _, ok := objects[opts.RunPrefix+packmanifest.FileName]; ok {
		m, _, err := packrun.FetchManifest(ctx, c, opts.bucket, opts.RunPrefix)
		if err != nil {
			return nil, err
		}
		if m.Run.RunID != opts.RunID {
			return nil, fmt.Errorf("%s holds a finished run with -run-id %q, not %q; "+
				"-resume carries on only an earlier attempt at the same run", where, m.Run.RunID, opts.RunID)
		}
		return &resumeState{complete: m}, nil
	}

	volumes := map[int]string{}
	var unknown []string
	for key := range objects {
		if m := volumeNameRe.FindStringSubmatch(strings.TrimPrefix(key, opts.RunPrefix)); m != nil {
			n, _ := strconv.Atoi(m[1])
			volumes[n] = key
		} else if rel := strings.TrimPrefix(key, opts.RunPrefix); rel == packmanifest.BaselineName || rel == packmanifest.DeletedName {
			// written just before the manifest by an attempt that
			// then failed, and written again
		} else {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		return nil, fmt.Errorf("%s holds objects that are not this run's volumes: %s; "+
			"-resume does not write over what it cannot account for", where, firstFew(unknown))
	}

	files, err := journalRecords(opts.Journal)
	if err != nil {
		return nil, fmt.Errorf("-journal: %w", err)
	}
	records := map[int]*packmanifest.Manifest{}
	for n, file := range files {
		m, err := readRecord(file)
		if err == nil {
			err = checkRecord(m, opts, opts.RunPrefix+fmt.Sprintf("vol_%06d.tar", n))
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		records[n] = m
	}

	var orphans []string
	for n, key := range volumes {
		if records[n] == nil {
			orphans = append(orphans, key)
		}
	}
	if len(orphans) > 0 {
		return nil, fmt.Errorf("%s holds volumes that -journal %s has no record of: %s; -resume cannot "+
			"tell what they hold, so it cannot keep them; point -journal at the directory the earlier "+
			"attempt used, or delete them and run again, and their members are packed anew",
			where, opts.Journal, firstFew(orphans))
	}

	st := &resumeState{members: map[string]bool{}, keys: map[string]string{}, next: 1}
	var numbers []int
	for n := range records {
		numbers = append(numbers, n)
	}
	sort.Ints(numbers)
	for _, n := range numbers {
		volKey, ok := volumes[n]
		if !ok {
			st.uncommitted = append(st.uncommitted, filepath.Base(files[n]))
			continue
		}
		v := records[n].Volumes[0]
		if v.Size != objects[volKey] {
			return nil, fmt.Errorf("%s records %d bytes, but %s/%s is %d", files[n], v.Size,
				opts.bucket, volKey, objects[volKey])
		}
		attr, err := getObjectAttributes(ctx, opts.bucket, volKey, opts)
		if err != nil {
			return nil, fmt.Errorf("fetching the attributes of %s/%s: %w", opts.bucket, volKey, err)
		}
		if err := matchObject(v, attr); err != nil {
			return nil, fmt.Errorf("%s/%s is not the volume %s records: %w", opts.bucket, volKey, files[n], err)
		}
		st.kept = append(st.kept, &builtVolume{
			plan:    &plannedVolume{number: n, key: volKey},
			members: records[n].Members,
			size:    v.Size,
			sha256:  v.SHA256,
			object:  objectID{algo: v.ChecksumAlgorithm, checksum: v.Checksum, etag: v.ETag},
		})
		for _, mr := range records[n].Members {
			st.members[mr.Name()] = true
			st.keys[mr.Key] = mr.Name()
		}
		st.next = n + 1
	}

	committed := map[int]bool{}
	for _, v := range st.kept {
		committed[v.plan.number] = true
	}
	if st.adopted, err = loadAdoptions(ctx, opts, c, committed); err != nil {
		return nil, err
	}
	for _, a := range st.adopted {
		for _, name := range a.names() {
			st.members[name] = true
		}
		for k, name := range a.keyNames() {
			st.keys[k] = name
		}
		st.next = max(st.next, a.number+1)
	}
	return st, nil
}

// errTagsDiffer refuses an attempt that was made with -preserve-source-tags, or
// without it, by one that was not: the run would hold some members' tags
// and not others'.
func errTagsDiffer(had bool) error {
	if had {
		return errors.New("it was written by a run with -preserve-source-tags; give it again")
	}
	return errors.New("it was written by a run without -preserve-source-tags; leave it out")
}

// checkRecord checks that a journal record describes volKey of this run.
func checkRecord(m *packmanifest.Manifest, opts *Options, volKey string) error {
	switch {
	case m.Run.RunID != opts.RunID:
		return fmt.Errorf("it belongs to -run-id %q, not %q; -resume carries on only an earlier attempt at the same run",
			m.Run.RunID, opts.RunID)
	case m.Run.Bucket != opts.bucket || m.Run.Prefix != opts.RunPrefix:
		return fmt.Errorf("it was written for %s/%s, not %s/%s", m.Run.Bucket, m.Run.Prefix, opts.bucket, opts.RunPrefix)
	case m.Run.Source != opts.sourceName():
		return fmt.Errorf("it was written by a run reading from %s, not %s", describeSource(m.Run.Source), describeSource(opts.sourceName()))
	case m.Run.SourceTagsRead != opts.PreserveSourceTags:
		return errTagsDiffer(m.Run.SourceTagsRead)
	case m.Run.Since != opts.Since:
		return fmt.Errorf("it was written by a run -since %q, not %q", m.Run.Since, opts.Since)
	case m.Run.MaxBytes != opts.MaxBytes:
		return fmt.Errorf("it was written by a run with -max-bytes %d, not %d", m.Run.MaxBytes, opts.MaxBytes)
	case len(m.Volumes) != 1 || m.Volumes[0].Key != volKey:
		return fmt.Errorf("it does not describe %s alone", volKey)
	case m.Volumes[0].Members != len(m.Members):
		return fmt.Errorf("it counts %d members but lists %d", m.Volumes[0].Members, len(m.Members))
	}
	for _, mr := range m.Members {
		if mr.Volume != volKey {
			return fmt.Errorf("member %s is in %s, not %s", mr.Key, mr.Volume, volKey)
		}
	}
	return nil
}

// objectID is what the server will report for a committed volume, as far
// as it pins the object down: its checksum and its ETag.
type objectID struct {
	algo, checksum, etag string
}

// expectedObject is what the server reports once the upload hashed by hr is
// committed.  The uploader sends a stream of one part as a single
// PutObject, so more than one part means a multi-part object.
func expectedObject(hr *S3Hasher) objectID {
	algo := hr.ChecksumAlgorithm()
	id := objectID{algo: algo.String(), etag: hr.MD5Sum().Hex()}
	sum := hr.Sum()
	if hr.Count() > 1 {
		id.etag = hr.ETag()
		if !algo.FullObject() {
			sum = hr.SumOfSums()
		}
	}
	id.checksum = sum.Base64()
	return id
}

// checksumAlgorithms are those -checksum accepts, by name.
var checksumAlgorithms = []*ChecksumAlgorithm{ChecksumAlgorithmSHA256, ChecksumAlgorithmSHA1,
	ChecksumAlgorithmCRC32C, ChecksumAlgorithmCRC32, ChecksumAlgorithmCRC64NVME}

// matchObject checks the server's account of a volume against its record:
// the size, then the checksum if the server reports one, or the ETag.
func matchObject(v packmanifest.VolumeRecord, attr *s3.GetObjectAttributesOutput) error {
	if attr.ObjectSize == nil || *attr.ObjectSize != v.Size {
		return fmt.Errorf("the server reports %d bytes, not %d", aws.ToInt64(attr.ObjectSize), v.Size)
	}
	if c := attr.Checksum; c != nil && v.Checksum != "" {
		for _, algo := range checksumAlgorithms {
			if algo.String() != v.ChecksumAlgorithm {
				continue
			}
			got := checksumValue(algo, c.ChecksumCRC32, c.ChecksumCRC32C, c.ChecksumSHA1, c.ChecksumSHA256, c.ChecksumCRC64NVME)
			if got == "" {
				break
			}
			g, err := decodeChecksum(got)
			if err != nil {
				return err
			}
			w, err := decodeChecksum(v.Checksum)
			if err != nil {
				return err
			}
			if !bytes.Equal(g, w) {
				return fmt.Errorf("the server reports %s checksum %s, not %s", algo, got, v.Checksum)
			}
			return nil
		}
	}
	if etag := strings.Trim(aws.ToString(attr.ETag), `"`); etag != "" && v.ETag != "" {
		if !strings.EqualFold(etag, v.ETag) {
			return fmt.Errorf("the server reports ETag %s, not %s", etag, v.ETag)
		}
		return nil
	}
	return errors.New("the server reports neither its checksum nor an ETag to compare")
}

// writeRecord writes bv's journal record, durably, before its volume is
// committed.  It replaces any record an earlier attempt left for a volume
// of the same number that never became visible.
func writeRecord(opts *Options, started time.Time, bv *builtVolume) error {
	mw, err := packmanifest.NewWriter(opts.Journal)
	if err != nil {
		return err
	}
	// once renamed, the temp file's name is free for another volume's
	// record to reuse, so it must not be removed by that name
	renamed := false
	defer func() {
		if !renamed {
			mw.Discard()
		}
	}()

	recs := []any{packmanifest.RunRecord{
		Type:       packmanifest.TypeRun,
		Format:     packmanifest.FormatVersion,
		Bucket:     opts.bucket,
		Prefix:     opts.RunPrefix,
		Started:    started.Format(time.RFC3339Nano),
		Completed:  time.Now().UTC().Format(time.RFC3339Nano),
		VolumeSize: opts.VolumeSize,
		PartSize:   opts.PartSize,
		Volumes:    1,
		Members:    len(bv.members),
		Skipped:    len(bv.skipped),
		RunID:      opts.RunID,
		Source:     opts.sourceName(),

		SourceTagsRead: opts.PreserveSourceTags,

		Since:    opts.Since,
		MaxBytes: opts.MaxBytes,
	}}
	for i := range bv.members {
		recs = append(recs, &bv.members[i])
	}
	for i := range bv.skipped {
		recs = append(recs, &bv.skipped[i])
	}
	recs = append(recs, bv.volumeRecord())
	for _, r := range recs {
		if err := mw.Write(r); err != nil {
			return err
		}
	}
	fh, err := mw.Finish()
	if err != nil {
		return err
	}
	if err := fh.Sync(); err != nil {
		return err
	}
	name := filepath.Join(opts.Journal, path.Base(bv.plan.key)+packmanifest.JournalSuffix)
	if err := os.Rename(fh.Name(), name); err != nil {
		return err
	}
	renamed = true
	if err := fh.Close(); err != nil {
		return err
	}
	// the rename is durable once the directory is; Windows cannot sync one
	if d, err := os.Open(opts.Journal); err == nil {
		d.Sync()
		d.Close()
	}
	return nil
}

// completeLine is the closing line for a run whose manifest -resume found
// already written, so that a caller reading the log sees how it ended.
func completeLine(opts *Options, m *packmanifest.Manifest) (int, string) {
	n := map[string]int{}
	for _, s := range m.Skipped {
		n[s.Reason]++
	}
	counts := fmt.Sprintf("%d volumes, %d members, %d skipped%s, %d tombstones%s",
		m.Run.Volumes, m.Run.Members, m.Run.Skipped, reasonCounts(n), m.Run.Tombstones, baselineCounts(&m.Run))
	if n[packmanifest.SkipError] > 0 {
		closing := fmt.Sprintf("pack run %s/%s is complete, but some inputs could not be read: %s; "+
			"see the skipped records in its manifest", opts.bucket, opts.RunPrefix, counts)
		if opts.SkippedOK {
			return exitOK, closing
		}
		return exitFailure, closing
	}
	return exitOK, fmt.Sprintf("pack run %s/%s complete: %s", opts.bucket, opts.RunPrefix, counts)
}

// describeKept says what -resume kept, for the log.
func describeKept(st *resumeState) string {
	members := 0
	for _, v := range st.kept {
		members += len(v.members)
	}
	return fmt.Sprintf("%s holding %s", plural(len(st.kept), "volume"), plural(members, "member"))
}

// plural gives n and the noun, with an s unless n is 1.
func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// describeSource says what a run record's source means, for a message.
func describeSource(source string) string {
	switch source {
	case "":
		return "local files"
	case "s3url":
		return "a list of s3:// URLs"
	}
	return source
}
