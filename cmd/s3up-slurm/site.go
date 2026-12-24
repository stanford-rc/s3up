package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// A Site holds the facts about a cluster and an object store that every
// generated job depends on but no researcher should have to type: which
// partition to submit to, how many concurrent writes the service tolerates,
// where node-local scratch appears, and how fast a transfer actually goes.
//
// These are data rather than a second program so that another cluster needs
// a file, not a fork.  Every field can still be overridden by a flag, and
// review prints which site file a plan was built from.
type Site struct {
	// Name identifies the site in review output.
	Name string `json:"name"`

	// Endpoint is recorded for the reader's benefit.  s3up resolves the
	// real endpoint from the AWS profile; this is not passed to it.
	Endpoint string `json:"endpoint"`

	// Partition is the Slurm partition for the pack and verify arrays.
	// The built-in defaults leave it empty, so prep asks for -partition:
	// which partition is right depends on who is running, and someone
	// with an owner partition should not land in normal's queue by
	// default.  A site file may still set one.
	Partition string `json:"partition"`

	// MaxTime caps the derived --time when the partition itself has no
	// limit.  Otherwise the partition's MaxTime, read from Slurm, is the
	// cap.
	MaxTime Duration `json:"max_time"`

	// ConcurrentWriteCap is the number of concurrent write requests the
	// object store accepts from one user before it answers Status 503
	// (Service Unavailable).  tasks x objects x parts must stay under it.
	ConcurrentWriteCap int `json:"concurrent_write_cap"`

	// ConcurrentReadCap is the same budget for reads, which the verify
	// array spends.
	ConcurrentReadCap int `json:"concurrent_read_cap"`

	// AssumedRate is the per-task transfer rate used to turn a shard
	// size into a --time.  Set it below what the cluster actually
	// achieves: it is a safety margin, not a prediction.
	AssumedRate ByteSize `json:"assumed_rate_per_second"`

	// AssumedFileRate is the files a pack task is taken to open and read
	// in a second, apart from moving their bytes, which is most of the
	// work when files are small.  Zero leaves files out of the --time.
	AssumedFileRate int `json:"assumed_files_per_second"`

	// TempDirVar names the environment variable holding node-local
	// scratch, which s3up buffers parts in.  Empty means no node-local
	// scratch, and -use-temp-dir is left off.
	TempDirVar string `json:"temp_dir_var"`

	// S3up is the path to the s3up binary in generated jobs.
	S3up string `json:"s3up"`

	// CPUsPerTask and MemPerTask size a pack task.
	CPUsPerTask int    `json:"cpus_per_task"`
	MemPerTask  string `json:"mem_per_task"`

	// Modules are module names loaded at the top of each generated job.
	Modules []string `json:"modules"`

	// From records where these values came from, for review.  It is
	// serialized into the plan so that a review months later can say
	// which file the numbers came from.
	From string `json:"from"`
}

// DefaultSite is Sherlock talking to Elm.  The write and read caps are the
// service's, and the rate is below the ~47 MB/s a single pack task measured
// against Elm in December 2026.
func DefaultSite() Site {
	return Site{
		Name:               "sherlock/elm",
		Endpoint:           "https://campus.elm.stanford.edu:9000",
		MaxTime:            Duration(48 * time.Hour),
		ConcurrentWriteCap: 24,
		ConcurrentReadCap:  24,
		AssumedRate:        ByteSize(40 << 20),
		AssumedFileRate:    200,
		TempDirVar:         "L_SCRATCH_JOB",
		S3up:               "s3up",
		CPUsPerTask:        2,
		MemPerTask:         "8G",
		From:               "built-in defaults",
	}
}

// packWork is what packing files of bytes in all costs a task, as the bytes
// it could have moved in the time.
func (s Site) packWork(bytes int64, files int) int64 {
	if s.AssumedFileRate < 1 {
		return bytes
	}
	return bytes + int64(files)*int64(s.AssumedRate)/int64(s.AssumedFileRate)
}

// packRates names the rates packWork assumes, for a message.
func (s Site) packRates() string {
	rates := fmt.Sprintf("%s/s", s.AssumedRate)
	if s.AssumedFileRate > 0 {
		rates += fmt.Sprintf(" and %d files/s", s.AssumedFileRate)
	}
	return rates
}

// LoadSite returns the built-in defaults overlaid with the JSON file at
// path.  An empty path checks $S3UP_SLURM_SITE and then returns the
// defaults unchanged.
func LoadSite(path string) (Site, error) {
	s := DefaultSite()

	if path == "" {
		path = os.Getenv("S3UP_SLURM_SITE")
	}
	if path == "" {
		return s, nil
	}

	b, err := os.ReadFile(path)
	if err != nil {
		return s, fmt.Errorf("site file: %w", err)
	}
	// Decoding onto the populated struct leaves any field the file omits
	// at its default, so a site file only has to say what differs.
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("site file %s: %w", path, err)
	}
	s.From = path

	return s, nil
}
