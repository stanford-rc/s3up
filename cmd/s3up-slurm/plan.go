package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// planFile is the session's state, written by prep and read by every other
// verb.  The generated job files are the thing that runs; this records what
// they were generated from, so review can check that the two still agree.
const planFile = "plan.json"

// planFormat is bumped when a field changes meaning.  A tool that does not
// know the format refuses the session rather than guessing.
const planFormat = 1

// A Shard is one pack task: a list of paths, and the run prefix its volumes
// and manifest go to.
//
// Prefix is recorded rather than derived from Number because a resume with
// --keep-failed retries into shard-017.try2/, and from that point on the
// mapping from task index to prefix is no longer a convention the index
// build or status could reconstruct.
type Shard struct {
	Number int    `json:"number"`
	Prefix string `json:"prefix"`
	Files  int    `json:"files"`
	Bytes  int64  `json:"bytes"`

	// Attempt is 1 for the first run of this shard and increments on a
	// resume that preserves the failed attempt.
	Attempt int `json:"attempt"`
}

// List returns the shard's path list, relative to the session directory.
func (s Shard) List() string {
	return filepath.Join("shards", fmt.Sprintf("shard-%03d.nul", s.Number))
}

// A Plan is one packing run.
type Plan struct {
	Format int    `json:"format"`
	Label  string `json:"label"`

	// Source is the directory that was walked, after symlink resolution.
	// A plan made from a file list has List instead: the list's path, or
	// "-" for standard input.
	Source string `json:"source"`
	List   string `json:"list,omitempty"`

	// Bucket and Prefix are the destination, exactly as the user gave
	// it.  Prefix ends in "/", or is empty for the bucket's top level.
	// prep refused it unless it held no objects, so the run owns it, but
	// anything that deletes on the run's behalf must stay inside the
	// shard prefixes: the user may add other things here afterwards.
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix"`

	Profile string `json:"profile"`

	Created time.Time `json:"created"`
	Walked  time.Time `json:"walked"`

	// Files and Bytes are what the walk found, before sharding.  Files
	// counts every path in the plan, of which Dirs are directories and
	// Symlinks symbolic links.
	Files    int   `json:"files"`
	Bytes    int64 `json:"bytes"`
	Dirs     int   `json:"dirs,omitempty"`
	Symlinks int   `json:"symlinks,omitempty"`

	// What the walk could not see.  Unlisted counts directories and files
	// it could not list or stat; nothing under them is in the plan.
	// Unreadable counts files in the plan that failed the read check, whose
	// paths are in unreadable.nul; pack will skip each one and record it in
	// its shard's manifest.  ReadChecked is false when prep ran with
	// -skip-read-check, and in a plan made before the check existed.
	Unlisted    int  `json:"unlisted"`
	Unreadable  int  `json:"unreadable"`
	ReadChecked bool `json:"read_checked"`

	// Encoded counts files whose names are not valid S3 keys; see
	// WalkResult.  It is information, not a problem.
	Encoded int `json:"encoded,omitempty"`

	// Excluded counts the devices, sockets and FIFOs a walk left out,
	// whose paths are in excluded.nul.  It is information, not a
	// problem, and zero for a list, which keeps such paths in the plan.
	Excluded int `json:"excluded,omitempty"`

	// ListMissing and ListNotRegular count listed paths that did not
	// exist, or were devices, sockets or FIFOs, when prep read the list.  They
	// are in the plan, and pack will record each as skipped.
	// ListDuplicates counts listed paths dropped as repeats.
	ListMissing    int `json:"list_missing,omitempty"`
	ListNotRegular int `json:"list_not_regular,omitempty"`
	ListDuplicates int `json:"list_duplicates,omitempty"`

	ShardSize ByteSize `json:"shard_size"`
	Shards    []Shard  `json:"shards"`

	// ShardFiles is the most files, directories and links a shard may
	// hold, or 0 for no limit.
	ShardFiles int `json:"shard_files,omitempty"`

	// Slurm settings the job files were generated with.  Partition is
	// the name; PartitionFacts is what Slurm said about it at prep, and
	// review reads it again.  A plan made before prep read the
	// partition has an empty PartitionFacts.
	Partition      string    `json:"partition"`
	PartitionFacts Partition `json:"partition_facts"`
	Throttle       int       `json:"throttle"`
	PackTime       Duration  `json:"pack_time"`
	CPUsPerTask    int       `json:"cpus_per_task"`
	MemPerTask     string    `json:"mem_per_task"`

	// The verify array: one task per shard, each checking its shard's
	// whole run with s3up -extract -verify-only.  Zero in a plan made
	// before verify.job was generated.
	VerifyThrottle          int      `json:"verify_throttle"`
	VerifyTime              Duration `json:"verify_time"`
	VerifyConcurrentObjects int      `json:"verify_concurrent_objects"`
	VerifyCPUsPerTask       int      `json:"verify_cpus_per_task"`
	VerifyMemPerTask        string   `json:"verify_mem_per_task"`

	// s3up settings the job files were generated with.
	S3up              string `json:"s3up"`
	ConcurrentObjects int    `json:"concurrent_objects"`
	ConcurrentParts   int    `json:"concurrent_parts"`
	Checksum          string `json:"checksum"`
	TempDirVar        string `json:"temp_dir_var"`

	// Site records which defaults built this plan, so review can say.
	Site Site `json:"site"`

	// dir is the session directory, set on load, not serialized.
	dir string

	// nowReadable counts the files that the last recheckUnreadable found
	// readable again, for the note that says so.  Not serialized.
	nowReadable int
}

// Dir returns the session directory.
func (p *Plan) Dir() string { return p.dir }

// WriteSlots is the number of concurrent write requests this plan asks the
// service for when the array is running at full throttle.
func (p *Plan) WriteSlots() int {
	return p.Throttle * p.ConcurrentObjects * p.ConcurrentParts
}

// ReadSlots is the number of concurrent read requests the verify array asks
// the service for at full throttle: one GET in flight per volume being read.
func (p *Plan) ReadSlots() int {
	return p.VerifyThrottle * p.VerifyConcurrentObjects
}

// BufferPerTask is the node-local scratch one pack task needs: one buffered
// part per part worker, plus the one being read, per object in flight.
func (p *Plan) BufferPerTask(partSize int64) int64 {
	return int64(p.ConcurrentObjects) * int64(p.ConcurrentParts+1) * partSize
}

// slowestPack returns the shard that takes longest to pack, which is what
// the pack array's --time has to cover, and its packWork.
func (p *Plan) slowestPack() (slowest Shard, work int64) {
	for _, s := range p.Shards {
		if w := p.Site.packWork(s.Bytes, s.Files); w > work {
			slowest, work = s, w
		}
	}
	return slowest, work
}

// manyFiles is the number of files in a shard that is worth a note: about
// 40 minutes of opening files at the default AssumedFileRate.
const manyFiles = 500_000

// mostFiles returns the most files any one shard holds.
func (p *Plan) mostFiles() (n int) {
	for _, s := range p.Shards {
		n = max(n, s.Files)
	}
	return n
}

// LargestShard returns the biggest shard by bytes, which is what the verify
// array's --time has to cover: it reads volumes, not files.
func (p *Plan) LargestShard() int64 {
	var max int64
	for _, s := range p.Shards {
		if s.Bytes > max {
			max = s.Bytes
		}
	}
	return max
}

// Save writes the plan to the session directory.
func (p *Plan) Save() error {
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')

	// Write and rename, so an interrupted save cannot leave a session
	// with a half-written plan that the other verbs would then read.
	tmp := filepath.Join(p.dir, planFile+".tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(p.dir, planFile))
}

// LoadPlan reads the plan from a session directory.
func LoadPlan(dir string) (*Plan, error) {
	b, err := os.ReadFile(filepath.Join(dir, planFile))
	if err != nil {
		return nil, err
	}
	p := &Plan{}
	if err := json.Unmarshal(b, p); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(dir, planFile), err)
	}
	if p.Format != planFormat {
		return nil, fmt.Errorf("%s: plan format %d is not supported (want %d)",
			dir, p.Format, planFormat)
	}
	p.dir = dir
	return p, nil
}
