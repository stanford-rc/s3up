package main

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/stanford-rc/s3up/internal/bytesize"
)

// ByteSize is bytesize.Size under a local name, so that this command's flags
// and its plan file speak the same sizes s3up's own flags do.
type ByteSize = bytesize.Size

// Duration is a time.Duration that reads and writes as a string in JSON and
// prints as Slurm's [days-]HH:MM:SS where a job file needs it.
type Duration time.Duration

func (d Duration) String() string { return time.Duration(d).String() }

// Set reads a Go duration, such as 2h15m, or a Slurm time, such as
// 02:15:00, 2-00:00:00 or a bare count of minutes, which is the form the
// job files show.  The two cannot be confused: a Go duration always has a
// unit, and a Slurm time never does.
func (d *Duration) Set(s string) error {
	v, err := time.ParseDuration(s)
	if err != nil {
		var ok bool
		if v, ok = parseSlurmTime(s); !ok {
			return fmt.Errorf("%q is neither a Go duration, such as 2h15m, nor a Slurm time, such as 02:15:00", s)
		}
	}
	if v < 0 {
		return errors.New("a time limit cannot be negative")
	}
	*d = Duration(v)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(strconv.Quote(d.String())), nil
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	s, err := strconv.Unquote(string(b))
	if err != nil {
		return err
	}
	return d.Set(s)
}

// Slurm renders the duration as Slurm's [days-]HH:MM:SS.  Slurm reads a bare
// number as minutes and HH:MM:SS as a time, so the form is never ambiguous.
func (d Duration) Slurm() string {
	t := time.Duration(d).Round(time.Second)
	days := int(t / (24 * time.Hour))
	t -= time.Duration(days) * 24 * time.Hour
	h := int(t / time.Hour)
	m := int(t % time.Hour / time.Minute)
	s := int(t % time.Minute / time.Second)
	if days > 0 {
		return strconv.Itoa(days) + "-" +
			pad2(h) + ":" + pad2(m) + ":" + pad2(s)
	}
	return pad2(h) + ":" + pad2(m) + ":" + pad2(s)
}

func pad2(n int) string {
	if n < 10 {
		return "0" + strconv.Itoa(n)
	}
	return strconv.Itoa(n)
}
