package main

import (
	"bytes"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The Slurm commands prep and review read a partition's facts from.
var (
	scontrolCommand = "scontrol"
	sacctmgrCommand = "sacctmgr"
	sinfoCommand    = "sinfo"
)

// A Partition is what Slurm says about the partition a session's arrays
// run in, read at prep and again at review, so that the time limit and the
// per-user limits come from the cluster rather than from built-in numbers.
type Partition struct {
	Name string `json:"name"`

	// MaxTime is the longest --time the partition accepts; zero means
	// UNLIMITED.
	MaxTime Duration `json:"max_time"`

	// PreemptMode is OFF for a partition whose jobs run to the end.
	// Anything else (REQUEUE, CANCEL, SUSPEND) can stop a pack task
	// partway, and pack does not resume.
	PreemptMode string `json:"preempt_mode"`

	// QOS is the partition's own QOS, whose per-user limits apply to
	// every job in it.  Empty when the partition has none.
	QOS string `json:"qos,omitempty"`

	// The QOS's per-user limits; zero means none.  MaxSubmit counts
	// every array task queued or running; MaxJobs counts those running.
	MaxJobs   int      `json:"max_jobs_per_user,omitempty"`
	MaxSubmit int      `json:"max_submit_per_user,omitempty"`
	MaxCPUs   int      `json:"max_cpus_per_user,omitempty"`
	MaxMem    ByteSize `json:"max_mem_per_user,omitempty"`

	// LimitsUnknown is set when the QOS could not be read, so review
	// says the limits were not checked rather than that there are none.
	LimitsUnknown bool `json:"limits_unknown,omitempty"`
}

// Preempts reports whether a job in the partition can be stopped early.
func (pt Partition) Preempts() bool {
	return pt.PreemptMode != "" && !strings.EqualFold(pt.PreemptMode, "OFF")
}

func runSlurm(name string, args ...string) (string, error) {
	var out, errOut bytes.Buffer
	cmd := exec.Command(name, args...)
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(errOut.String())
		if msg == "" {
			msg = strings.TrimSpace(out.String())
		}
		return "", fmt.Errorf("%s %s: %v: %s", name, strings.Join(args, " "), err, msg)
	}
	return out.String(), nil
}

// readPartition asks scontrol for the partition and sacctmgr for its QOS.
// A partition scontrol does not know is an error; a QOS sacctmgr cannot
// read is not, because the limits are a check, not a requirement.
func readPartition(name string) (Partition, error) {
	out, err := runSlurm(scontrolCommand, "show", "partition", name, "--oneliner")
	if err != nil {
		return Partition{}, err
	}
	fields := map[string]string{}
	for _, tok := range strings.Fields(out) {
		if k, v, ok := strings.Cut(tok, "="); ok {
			fields[k] = v
		}
	}
	if fields["PartitionName"] != name {
		return Partition{}, fmt.Errorf("scontrol show partition %s printed no partition of that name", name)
	}

	pt := Partition{Name: name, PreemptMode: fields["PreemptMode"]}
	if v := fields["MaxTime"]; v != "" && v != "UNLIMITED" {
		d, ok := parseSlurmTime(v)
		if !ok {
			return Partition{}, fmt.Errorf("partition %s has MaxTime=%s, which is not a Slurm time", name, v)
		}
		pt.MaxTime = Duration(d)
	}
	if q := fields["QoS"]; q != "" && q != "N/A" {
		pt.QOS = q
		if err := readQOS(&pt); err != nil {
			pt.LimitsUnknown = true
		}
	}
	return pt, nil
}

// readQOS fills in the per-user limits of the partition's QOS.
func readQOS(pt *Partition) error {
	out, err := runSlurm(sacctmgrCommand, "--noheader", "--parsable2", "show", "qos", pt.QOS,
		"format=Name,MaxJobsPU,MaxSubmitPU,MaxTRESPU")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(out, "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 4 || f[0] != pt.QOS {
			continue
		}
		pt.MaxJobs, _ = strconv.Atoi(f[1])
		pt.MaxSubmit, _ = strconv.Atoi(f[2])
		for _, tres := range strings.Split(f[3], ",") {
			k, v, _ := strings.Cut(tres, "=")
			switch k {
			case "cpu":
				pt.MaxCPUs, _ = strconv.Atoi(v)
			case "mem":
				if m, ok := parseSlurmMem(v); ok {
					pt.MaxMem = m
				}
			}
		}
		return nil
	}
	return fmt.Errorf("sacctmgr has no QOS %s", pt.QOS)
}

// parseSlurmTime reads a Slurm time value: [days-]HH:MM:SS, HH:MM:SS,
// MM:SS or a bare count of minutes.  Every field is unsigned digits, so
// that "1--5" is refused rather than read as a day less five hours.
func parseSlurmTime(v string) (time.Duration, bool) {
	var days int
	if d, rest, found := strings.Cut(v, "-"); found {
		n, ok := unsigned(d)
		if !ok {
			return 0, false
		}
		days, v = n, rest
	}

	parts := strings.Split(v, ":")
	nums := make([]int, len(parts))
	for i, p := range parts {
		n, ok := unsigned(p)
		if !ok {
			return 0, false
		}
		nums[i] = n
	}

	d := time.Duration(days) * 24 * time.Hour
	switch len(nums) {
	case 1:
		// Slurm reads a bare number as minutes, except after a
		// days- prefix, where it is hours.
		if days > 0 {
			d += time.Duration(nums[0]) * time.Hour
		} else {
			d += time.Duration(nums[0]) * time.Minute
		}
	case 2:
		if days > 0 {
			d += time.Duration(nums[0])*time.Hour + time.Duration(nums[1])*time.Minute
		} else {
			d += time.Duration(nums[0])*time.Minute + time.Duration(nums[1])*time.Second
		}
	case 3:
		d += time.Duration(nums[0])*time.Hour +
			time.Duration(nums[1])*time.Minute +
			time.Duration(nums[2])*time.Second
	default:
		return 0, false
	}
	return d, true
}

// unsigned reads a field of plain digits, with no sign.
func unsigned(s string) (int, bool) {
	if s == "" || strings.Trim(s, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	return n, err == nil
}

// parseSlurmMem reads a Slurm memory size: a count with an optional K, M,
// G or T suffix, in binary units, and megabytes when there is none.
func parseSlurmMem(v string) (ByteSize, bool) {
	mult := int64(1 << 20)
	if n := len(v); n > 0 {
		switch strings.ToUpper(v[n-1:]) {
		case "K":
			mult, v = 1<<10, v[:n-1]
		case "M":
			mult, v = 1<<20, v[:n-1]
		case "G":
			mult, v = 1<<30, v[:n-1]
		case "T":
			mult, v = 1<<40, v[:n-1]
		}
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return ByteSize(n * mult), true
}

// partitionChoices lists the partitions sinfo shows, with their time
// limits, for the error prep gives when -partition is missing.  It returns
// "" when sinfo cannot be asked.
func partitionChoices() string {
	out, err := runSlurm(sinfoCommand, "--noheader", "--format=%R %l")
	if err != nil {
		return ""
	}
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		l := fmt.Sprintf("  %-16s max %s", f[0], f[1])
		if !slices.Contains(lines, l) {
			lines = append(lines, l)
		}
	}
	return strings.Join(lines, "\n")
}
