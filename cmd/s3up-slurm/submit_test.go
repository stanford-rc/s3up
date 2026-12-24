package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// fakeSlurm puts stand-in sbatch and squeue scripts first on PATH.
//
// sbatch appends "<cwd>|<args>" to sbatch.log and prints the next job ID
// from 1000 up, or, when FAKE_SBATCH_OUT is set, prints that and exits
// with FAKE_SBATCH_EXIT.  squeue prints the file "queue", which holds
// "<base id>|<name>" lines, or with --array the file "tasks", and exits
// with FAKE_SQUEUE_EXIT.  sacct prints the file "sacct.out", or fails when
// FAKE_SACCT_EXIT is set.
type fakeSlurm struct {
	t   *testing.T
	dir string
}

func newFakeSlurm(t *testing.T) *fakeSlurm {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not installed")
	}
	dir := t.TempDir()
	scripts := map[string]string{
		"sbatch": `#!/bin/bash
echo "$PWD|$*" >> "$FAKE_SLURM/sbatch.log"
if [ -n "${FAKE_SBATCH_OUT:-}" ]; then
    printf '%s\n' "$FAKE_SBATCH_OUT"
    echo "sbatch: error: from the fake" >&2
    exit "${FAKE_SBATCH_EXIT:-0}"
fi
n=$(cat "$FAKE_SLURM/next" 2>/dev/null || echo 1000)
echo $((n + 1)) > "$FAKE_SLURM/next"
echo "$n"
`,
		"squeue": `#!/bin/bash
echo "$*" >> "$FAKE_SLURM/squeue.log"
case " $* " in
*" --array "*) cat "$FAKE_SLURM/tasks" 2>/dev/null ;;
*) cat "$FAKE_SLURM/queue" 2>/dev/null ;;
esac
if [ "${FAKE_SQUEUE_EXIT:-0}" != 0 ]; then
    echo "squeue: error: from the fake" >&2
fi
exit "${FAKE_SQUEUE_EXIT:-0}"
`,
		// srun runs its command in place, after recording the step's
		// process ID, which exec keeps, and its name.  Like the real
		// one, it reads all of its standard input to pass on to the
		// step, so a job that loops over a file on stdin must give it
		// another.
		"srun": `#!/bin/bash
name=
while [ $# -gt 0 ]; do
    case "$1" in
    --job-name=*) name=${1#--job-name=}; shift ;;
    --*) shift ;;
    *) break ;;
    esac
done
echo "$$|$name|$1" >> "$FAKE_SLURM/srun.log"
in=$(mktemp "$FAKE_SLURM/stdin.XXXXXX")
cat > "$in"
exec "$@" < "$in"
`,
		"sacct": `#!/bin/bash
echo "$*" >> "$FAKE_SLURM/sacct.log"
if [ "${FAKE_SACCT_EXIT:-0}" != 0 ]; then
    echo "sacct: error: from the fake" >&2
    exit "$FAKE_SACCT_EXIT"
fi
# job steps are asked for without --allocations
case " $* " in
*" --allocations "*) cat "$FAKE_SLURM/sacct.out" 2>/dev/null || true ;;
*) cat "$FAKE_SLURM/sacct-steps.out" 2>/dev/null || true ;;
esac
`,
	}
	for name, body := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("FAKE_SLURM", dir)
	t.Setenv("FAKE_SBATCH_OUT", "")
	t.Setenv("FAKE_SBATCH_EXIT", "")
	t.Setenv("FAKE_SQUEUE_EXIT", "")
	t.Setenv("FAKE_SACCT_EXIT", "")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return &fakeSlurm{t: t, dir: dir}
}

// calls returns each sbatch invocation as its working directory and
// arguments.
func (s *fakeSlurm) calls() [][2]string {
	b, err := os.ReadFile(filepath.Join(s.dir, "sbatch.log"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		s.t.Fatal(err)
	}
	var out [][2]string
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		cwd, args, _ := strings.Cut(line, "|")
		out = append(out, [2]string{cwd, args})
	}
	return out
}

// queue sets what squeue reports.
func (s *fakeSlurm) queue(lines ...string) {
	s.t.Helper()
	body := strings.Join(lines, "\n")
	if body != "" {
		body += "\n"
	}
	if err := os.WriteFile(filepath.Join(s.dir, "queue"), []byte(body), 0o644); err != nil {
		s.t.Fatal(err)
	}
}

// write sets the contents of one of the fake's files.
func (s *fakeSlurm) write(name string, lines ...string) {
	s.t.Helper()
	body := strings.Join(lines, "\n")
	if body != "" {
		body += "\n"
	}
	if err := os.WriteFile(filepath.Join(s.dir, name), []byte(body), 0o644); err != nil {
		s.t.Fatal(err)
	}
}

// slurmSession preps a session against its own fake bucket and returns
// the fake, the session directory and its root.
func slurmSession(t *testing.T) (*s3fake.Server, string, string) {
	t.Helper()
	f := s3fake.New(t, "b")
	dir, code, stderr := prepRunTo(t, f, "b/packs/")
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	return f, dir, filepath.Dir(dir)
}

func runCmd(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestSubmit(t *testing.T) {
	slurm := newFakeSlurm(t)
	_, dir, root := slurmSession(t)
	label := filepath.Base(dir)

	// prep makes logs/, but a hand tidy may not have kept it, and
	// sbatch does not create the directory --output names: the job
	// would fail with nowhere to say why.
	if err := os.RemoveAll(filepath.Join(dir, logsDir)); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr := runCmd("submit", "-session-root", root, label, "--", "--account=x")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	calls := slurm.calls()
	if len(calls) != 1 {
		t.Fatalf("%d sbatch calls, want 1: %v", len(calls), calls)
	}
	// The session directory, so the job's relative paths resolve.
	if calls[0][0] != dir {
		t.Errorf("sbatch ran in %s, want %s", calls[0][0], dir)
	}
	if calls[0][1] != "--parsable --account=x pack.job" {
		t.Errorf("sbatch args %q", calls[0][1])
	}
	if _, err := os.Stat(filepath.Join(dir, logsDir)); err != nil {
		t.Errorf("logs directory: %s", err)
	}
	if !strings.Contains(stdout, "Pack array:    1000 ") ||
		!strings.Contains(stdout, "s3up-slurm verify "+label) {
		t.Errorf("stdout:\n%s", stdout)
	}

	subs, err := LoadSubmissions(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].Kind != kindPack || subs[0].JobID != "1000" ||
		subs[0].After != "" || subs[0].Submitted.IsZero() ||
		strings.Join(subs[0].Sbatch, " ") != "--parsable --account=x pack.job" {
		t.Errorf("recorded %+v", subs)
	}

	// A second submit would put a second pack array on prefixes the
	// first is writing; every one of its tasks would fail.
	code, _, stderr = runCmd("submit", "-session-root", root, label)
	if code != 1 || !strings.Contains(stderr, "already submitted as job 1000") {
		t.Errorf("second submit: exit %d: %s", code, stderr)
	}
	if n := len(slurm.calls()); n != 1 {
		t.Errorf("second submit ran sbatch: %d calls", n)
	}
}

func TestSubmitThenVerify(t *testing.T) {
	slurm := newFakeSlurm(t)
	_, dir, root := slurmSession(t)

	code, stdout, stderr := runCmd("submit", "-session-root", root, "-then-verify", filepath.Base(dir))
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	calls := slurm.calls()
	if len(calls) != 2 {
		t.Fatalf("%d sbatch calls, want 2: %v", len(calls), calls)
	}
	want := "--parsable --dependency=aftercorr:1000 --kill-on-invalid-dep=yes verify.job"
	if calls[1][0] != dir || calls[1][1] != want {
		t.Errorf("verify sbatch: %v, want %q in %s", calls[1], want, dir)
	}
	subs, _ := LoadSubmissions(dir)
	if len(subs) != 2 || subs[1].Kind != kindVerify || subs[1].JobID != "1001" || subs[1].After != "1000" {
		t.Errorf("recorded %+v", subs)
	}
	if !strings.Contains(stdout, "Verify array:  1001 ") {
		t.Errorf("stdout:\n%s", stdout)
	}
}

// Every refusal must come before sbatch: the point of each one is a run
// that never reaches the queue.
func TestSubmitRefuses(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, f *s3fake.Server, slurm *fakeSlurm, dir string)
		args  []string
		want  string
	}{
		{
			"review problem",
			func(t *testing.T, f *s3fake.Server, slurm *fakeSlurm, dir string) {
				p, err := LoadPlan(dir)
				if err != nil {
					t.Fatal(err)
				}
				editJob(t, p, "--array=1-1%1", "--array=1-9%1")
			},
			nil, "nothing submitted",
		},
		{
			"prefix filled since prep",
			func(t *testing.T, f *s3fake.Server, slurm *fakeSlurm, dir string) {
				f.PutRaw("b", "packs/shard-001/vol_000001.tar", []byte("someone else's"))
			},
			nil, "already holds objects",
		},
		{
			"submitted by hand with submit.sh",
			func(t *testing.T, f *s3fake.Server, slurm *fakeSlurm, dir string) {
				slurm.queue("555|s3up-pack:" + filepath.Base(dir))
			},
			nil, "job 555 (s3up-pack:",
		},
		{
			"squeue broken",
			func(t *testing.T, f *s3fake.Server, slurm *fakeSlurm, dir string) {
				t.Setenv("FAKE_SQUEUE_EXIT", "1")
			},
			nil, "squeue: exit status 1: squeue: error: from the fake",
		},
		{
			"older session with -then-verify",
			func(t *testing.T, f *s3fake.Server, slurm *fakeSlurm, dir string) {
				p, err := LoadPlan(dir)
				if err != nil {
					t.Fatal(err)
				}
				p.VerifyThrottle = 0
				if err := p.Save(); err != nil {
					t.Fatal(err)
				}
				os.Remove(filepath.Join(dir, verifyJob))
			},
			[]string{"-then-verify"}, "predates verify.job",
		},
		{"no label", nil, []string{}, ""},
		{"stray argument", nil, []string{"LABEL", "extra"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slurm := newFakeSlurm(t)
			f, dir, root := slurmSession(t)
			if tc.setup != nil {
				tc.setup(t, f, slurm, dir)
			}
			args := append([]string{"submit", "-session-root", root}, tc.args...)
			switch {
			case tc.args == nil:
				args = append(args, filepath.Base(dir))
			case len(tc.args) > 0 && tc.args[0] == "-then-verify":
				args = append(args, filepath.Base(dir))
			default:
				for i, a := range args {
					if a == "LABEL" {
						args[i] = filepath.Base(dir)
					}
				}
			}

			code, stdout, stderr := runCmd(args...)
			if tc.want == "" {
				if code != 2 {
					t.Errorf("exit %d, want 2: %s", code, stderr)
				}
			} else if code != 1 || !strings.Contains(stdout+stderr, tc.want) {
				t.Errorf("exit %d, want 1 and %q:\n%s%s", code, tc.want, stdout, stderr)
			}
			if n := len(slurm.calls()); n != 0 {
				t.Errorf("sbatch ran %d times", n)
			}
			if subs, _ := LoadSubmissions(dir); len(subs) != 0 {
				t.Errorf("recorded %+v", subs)
			}
		})
	}
}

func TestSubmitSbatchFailures(t *testing.T) {
	for _, tc := range []struct {
		name, out, exit, want string
	}{
		// sbatch's own refusal reaches the user.
		{"refused", "", "1", "sbatch: error: from the fake"},
		// Exit 0 with no job ID may still have submitted something,
		// and nothing is recorded to stop a second try.
		{"unparsable", "Submitted batch job 77", "0", "check squeue --me before submitting again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newFakeSlurm(t)
			_, dir, root := slurmSession(t)
			t.Setenv("FAKE_SBATCH_OUT", tc.out)
			t.Setenv("FAKE_SBATCH_EXIT", tc.exit)
			if tc.out == "" {
				t.Setenv("FAKE_SBATCH_OUT", " ")
			}

			code, _, stderr := runCmd("submit", "-session-root", root, filepath.Base(dir))
			if code != 1 || !strings.Contains(stderr, tc.want) {
				t.Errorf("exit %d, want 1 and %q: %s", code, tc.want, stderr)
			}
			if subs, _ := LoadSubmissions(dir); len(subs) != 0 {
				t.Errorf("recorded %+v", subs)
			}
		})
	}
}

func TestVerify(t *testing.T) {
	for _, tc := range []struct {
		name  string
		queue func(label string) []string
		// whether a pack submission is on record, as job 1000
		recorded bool
		wantArgs string
		wantErr  string
	}{
		{
			// Chained while any pack task is still queued, or a check
			// would start before its shard had packed.
			name:     "pack still queued",
			queue:    func(string) []string { return []string{"1000|s3up-pack:x"} },
			recorded: true,
			wantArgs: "--parsable --dependency=aftercorr:1000 --kill-on-invalid-dep=yes verify.job",
		},
		{
			// Slurm refuses a dependency on a job it has forgotten,
			// so a finished pack array means start now.
			name:     "pack finished",
			queue:    func(string) []string { return nil },
			recorded: true,
			wantArgs: "--parsable verify.job",
		},
		{
			name: "pack submitted by hand and still queued",
			queue: func(label string) []string {
				return []string{"4242|s3up-pack:" + label}
			},
			wantArgs: "--parsable --dependency=aftercorr:4242 --kill-on-invalid-dep=yes verify.job",
		},
		{
			name: "verify submitted by hand and still queued",
			queue: func(label string) []string {
				return []string{"4343|s3up-verify:" + label}
			},
			wantErr: "job 4343 (s3up-verify:",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slurm := newFakeSlurm(t)
			_, dir, root := slurmSession(t)
			label := filepath.Base(dir)
			if tc.recorded {
				if code, out, errs := runCmd("submit", "-session-root", root, label); code != 0 {
					t.Fatalf("submit: exit %d: %s%s", code, out, errs)
				}
			}
			slurm.queue(tc.queue(label)...)

			code, stdout, stderr := runCmd("verify", "-session-root", root, label)
			calls := slurm.calls()
			if tc.recorded {
				calls = calls[1:]
			}
			if tc.wantErr != "" {
				if code != 1 || !strings.Contains(stderr, tc.wantErr) {
					t.Errorf("exit %d, want 1 and %q: %s", code, tc.wantErr, stderr)
				}
				if len(calls) != 0 {
					t.Errorf("sbatch ran: %v", calls)
				}
				return
			}
			if code != 0 {
				t.Fatalf("exit %d: %s%s", code, stdout, stderr)
			}
			if len(calls) != 1 || calls[0][0] != dir || calls[0][1] != tc.wantArgs {
				t.Errorf("sbatch %v, want %q in %s", calls, tc.wantArgs, dir)
			}
			if v := Last(mustSubs(t, dir), kindVerify); v == nil {
				t.Error("verify not recorded")
			}
		})
	}
}

func TestVerifyAgain(t *testing.T) {
	slurm := newFakeSlurm(t)
	_, dir, root := slurmSession(t)
	label := filepath.Base(dir)

	if code, out, errs := runCmd("verify", "-session-root", root, label); code != 0 {
		t.Fatalf("exit %d: %s%s", code, out, errs)
	}

	// Two verify arrays over one run double the reads for nothing.
	slurm.queue("1000|anything")
	code, _, stderr := runCmd("verify", "-session-root", root, label)
	if code != 1 || !strings.Contains(stderr, "verify array 1000 for "+label+" is still queued") {
		t.Errorf("while queued: exit %d: %s", code, stderr)
	}

	// Once it has left the queue, checking the run again later is the
	// whole point of a separate verb, passing a longer limit for tape.
	slurm.queue()
	code, out, stderr := runCmd("verify", "-session-root", root, label, "--", "--time=12:00:00")
	if code != 0 {
		t.Fatalf("again: exit %d: %s%s", code, out, stderr)
	}
	calls := slurm.calls()
	if len(calls) != 2 || calls[1][1] != "--parsable --time=12:00:00 verify.job" {
		t.Errorf("sbatch calls %v", calls)
	}
	var verifies int
	for _, s := range mustSubs(t, dir) {
		if s.Kind == kindVerify {
			verifies++
		}
	}
	if verifies != 2 {
		t.Errorf("%d verify records, want 2", verifies)
	}
}

func TestVerifyOlderSession(t *testing.T) {
	slurm := newFakeSlurm(t)
	_, dir, root := slurmSession(t)
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	p.VerifyThrottle = 0
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}
	os.Remove(filepath.Join(dir, verifyJob))

	code, _, stderr := runCmd("verify", "-session-root", root, filepath.Base(dir))
	if code != 1 || !strings.Contains(stderr, "predates verify.job") {
		t.Errorf("exit %d: %s", code, stderr)
	}
	if n := len(slurm.calls()); n != 0 {
		t.Errorf("sbatch ran %d times", n)
	}
}

func TestParseParsable(t *testing.T) {
	for in, want := range map[string][3]string{
		"123\n":             {"123", "", "true"},
		"123;sherlock\n":    {"123", "sherlock", "true"},
		"warning\n456\n":    {"456", "", "true"},
		"":                  {"", "", "false"},
		"Submitted job 12":  {"", "", "false"},
		"12a":               {"", "", "false"},
		";sherlock":         {"", "", "false"},
		"\n\n789;c\n\n":     {"789", "c", "true"},
		"sbatch: error: no": {"", "", "false"},
	} {
		id, cluster, ok := parseParsable(in)
		got := [3]string{id, cluster, map[bool]string{true: "true", false: "false"}[ok]}
		if got != want {
			t.Errorf("parseParsable(%q) = %v, want %v", in, got, want)
		}
	}
}

func mustSubs(t *testing.T, dir string) []Submission {
	t.Helper()
	subs, err := LoadSubmissions(dir)
	if err != nil {
		t.Fatal(err)
	}
	return subs
}
