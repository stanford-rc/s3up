//go:build !windows

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// guideBefore is what happens in the world between one command in GUIDE.md
// and the next, as shell commands to run before the first command that
// contains the key.
var guideBefore = map[string]string{
	"-since project/2026-12/": `
echo new > /data/project/notes/new.txt
rm /data/project/images/scan-2.tif`,

	// an attempt that stops after its first volume, and a file changed
	// since the last run for it to have packed
	"-pack -resume": `
echo newer > /data/project/notes/new.txt; echo x > /data/project/notes/x.txt
! s3up -pack -bucket my-bucket -run-prefix project/2027-02/ \
    -since project/2027-01/ -journal ~/.s3up/project-2027-02 \
    -- sh -c 'printf "%s\0" /data/project/notes/new.txt; exit 1'`,

	"-patches project/2027-03/": `
echo secret > /data/project/notes/private.txt
chmod 000 /data/project/notes/private.txt
! s3up -pack -bucket my-bucket -run-prefix project/2027-03/ -since project/2027-02/ \
    -- find /data/project -print0
chmod 600 /data/project/notes/private.txt`,

	// a restore of the newest state now has the patched file; then task 2
	// fails, and another shard skips a file
	"submit -then-verify": `
mkdir /scratch/patched
s3up -extract -bucket my-bucket -run-prefix project/ -restore source \
    -o /scratch/patched -strip /data/project
chmod 000 /data/project/notes/private.txt
echo 2 > "$FAKE_SLURM/fail"`,
	"s3up-slurm patch": `chmod 600 /data/project/notes/private.txt`,

	"-bucket backup -key lab/ \\\n": `
s3up -bucket lab-data -key images/ -recursive /data/project/images/`,
	"-newer 2026-12-24": `
s3up -bucket lab-data -key images/ /data/reports/q1.pdf`,
	"-since lab-pack/2026-12/": `
s3up -bucket lab-data -key images/ /data/reports/q2.pdf`,
}

// guideOutput is where output that GUIDE.md shows comes from, when it is
// not from the command above it.
var guideOutput = map[string]string{
	"skipping /data/project/notes/private.txt": "before -patches project/2027-03/",
	"error uploading object my-bucket/backups/": `s3up -bucket my-bucket \
    -key backups/mydb-2026-12-24.dump -- pg_dump --fail`,
}

// TestGuide runs every command in GUIDE.md, in order, as a reader would,
// and checks that each works and prints what the guide shows.  Slurm and
// the database are stand-ins; the tasks of a job really run.
func TestGuide(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read the files that the guide cannot")
	}
	for _, tool := range []string{"bash", "go", "tar", "gzip", "find"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
	_, noAWS := exec.LookPath("aws")

	root := newGuideWorld(t, "my-bucket", "backup", "lab-data")
	last := "" // the output of the last commands
	label := ""

	shell := func(script string) (string, error) {
		script = strings.ReplaceAll(script, "<label>", label)
		// more than one shard
		script = strings.ReplaceAll(script, "s3up-slurm prep ", "s3up-slurm prep -shard-files 5 ")
		// not ${root}/data, a path of which only part is ours
		script = regexp.MustCompile(`(^|[\s'"])/(data|scratch)\b`).ReplaceAllString(script, "${1}"+root+"/${2}")
		cmd := exec.Command("bash", "-e", "-o", "pipefail", "-c", script)
		cmd.Dir = filepath.Join(root, "work")
		out, err := cmd.CombinedOutput()
		s := strings.ReplaceAll(string(out), root+"/", "/")
		return strings.ReplaceAll(s, strings.TrimPrefix(root, "/")+"/", ""), err
	}

	before := map[string]string{}
	for k, v := range guideBefore {
		before[k] = v
	}
	runBefore := func(k string) string {
		out, err := shell(before[k])
		t.Logf("before %q:\n%s", k, out)
		if err != nil {
			t.Fatalf("before %q: %v\n%s", k, err, out)
		}
		delete(before, k)
		return out
	}
	for _, b := range guideBlocks(guideText) {
		if !strings.HasPrefix(b.text, "$ ") {
			for from, script := range guideOutput {
				if !strings.Contains(b.text, from) {
					continue
				}
				if name, ok := strings.CutPrefix(script, "before "); ok {
					last = runBefore(name)
				} else {
					last, _ = shell(script)
				}
			}
			for _, line := range strings.Split(strings.TrimSpace(b.text), "\n") {
				if line == "..." {
					continue
				}
				if !strings.Contains(guideNumbers(last), guideNumbers(line)) {
					t.Errorf("GUIDE.md:%d: the guide shows\n%s\nbut the command printed\n%s", b.line, line, last)
				}
			}
			continue
		}
		last = ""
		for _, c := range guideCommands(b.text) {
			if noAWS != nil && strings.HasPrefix(c, "aws ") {
				t.Logf("not run, as aws is not installed: %s", c)
				continue
			}
			for k := range before {
				if strings.Contains(c, k) {
					runBefore(k)
				}
			}
			out, err := shell(c)
			t.Logf("$ %s\n%s", c, out)
			wantErr := strings.Contains(c, "-run-prefix project/2027-01/") && strings.Contains(c, "scan-2.tif")
			if (err != nil) != wantErr {
				t.Fatalf("GUIDE.md:%d: %s: %v\n%s", b.line, c, err, out)
			}
			if m := regexp.MustCompile(`project\.\d{8}-\d{6}Z`).FindString(out); m != "" {
				label = m
			}
			last += out
		}
	}
	for k := range before {
		t.Errorf("no command in the guide contains %q", k)
	}

	// that the commands did what the guide says, beyond exiting 0
	for name, want := range map[string]bool{
		"work/readme.txt": true, "work/scan-2.tif": true, "work/private.txt": true,
		"scratch/restored/images/scan-2.tif": true, "scratch/restored/notes/readme.txt": true,
		"scratch/notes/readme.txt": true, "scratch/tifs/images/scan-1.tif": true, "scratch/tifs/notes": false,
		"scratch/january/notes/new.txt": true, "scratch/january/images/scan-1.tif": true, "scratch/january/images/scan-2.tif": false,
		"scratch/latest/images/scan-1.tif": true, "scratch/latest/images/scan-2.tif": false,
		"scratch/patched/notes/private.txt": true, "scratch/patched/notes/x.txt": true,
		"scratch/some/notes/new.txt": true, "scratch/some/images": false,
		"scratch/big/notes/private.txt": true, "scratch/big/images/scan-1.tif": true,
		"scratch/images/q2.pdf": true, "scratch/images/scan-1.tif": true,
	} {
		if _, err := os.Lstat(filepath.Join(root, name)); (err == nil) != want {
			t.Errorf("%s: exists = %v", name, err == nil)
		}
	}
}

type guideBlock struct {
	line int
	text string
}

// guideBlocks returns the code blocks of a document.
func guideBlocks(md string) []guideBlock {
	var out []guideBlock
	fenced := false
	for i, line := range strings.SplitAfter(md, "\n") {
		if strings.HasPrefix(line, "```") {
			if fenced = !fenced; fenced {
				out = append(out, guideBlock{line: i + 2})
			}
		} else if fenced {
			out[len(out)-1].text += line
		}
	}
	return out
}

// guideCommands splits a block at each prompt.
func guideCommands(block string) []string {
	var out []string
	for _, c := range strings.Split("\n"+block, "\n$ ")[1:] {
		out = append(out, strings.TrimSpace(c))
	}
	return out
}

var guideNumberRe = regexp.MustCompile(`\b[0-9a-f]{32}\b|\d[\d.]*([kKMGT]?i?B\b)?`)

// guideNumbers takes the numbers out of s, which differ from run to run, so
// that the rest can be compared.
func guideNumbers(s string) string {
	s = guideNumberRe.ReplaceAllString(s, "N")
	return strings.ReplaceAll(s, "volumes", "volume")
}

// newGuideWorld makes what the guide takes for granted: a server with these
// buckets, a profile for it, the files, s3up and s3up-slurm, Slurm and a
// database.  It returns the directory that stands for /.
func newGuideWorld(t *testing.T, buckets ...string) string {
	t.Helper()
	var endpoint, access, secret string
	if realBackend == nil {
		endpoint, access, secret = s3fake.New(t, buckets...).URL(), "fake-access-key", "fake-secret-key"
	} else {
		if os.Getenv("S3UP_TEST_MINIO") == "" {
			t.Skip("makes buckets, so runs only on a server of its own")
		}
		e := newTestS3(t)
		endpoint, access, secret = e.Endpoint, e.AccessKey, e.SecretKey
		for _, b := range buckets {
			if _, err := e.Client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(b)}); err != nil {
				t.Fatal(err)
			}
		}
	}

	root := t.TempDir()
	for i := range 3 {
		writeFile(t, root, fmt.Sprintf("data/project/images/scan-%d.tif", i+1), testData(300_000, uint64(i+1)))
		writeFile(t, root, fmt.Sprintf("data/reports/q%d.pdf", i+1), testData(5_000, uint64(i+10)))
	}
	writeFile(t, root, "data/project/notes/readme.txt", []byte("read me\n"))
	if err := os.Symlink("../images", filepath.Join(root, "data/project/notes/link")); err != nil {
		t.Fatal(err)
	}
	config, credentials := "", ""
	for _, p := range []string{"my-s3", "lab"} {
		config += fmt.Sprintf("[profile %s]\nregion = us-east-1\nendpoint_url = %s\n", p, endpoint)
		credentials += fmt.Sprintf("[%s]\naws_access_key_id = %s\naws_secret_access_key = %s\n", p, access, secret)
	}
	writeFile(t, root, "home/.aws/config", []byte(config))
	writeFile(t, root, "home/.aws/credentials", []byte(credentials))
	for _, dir := range []string{"work", "slurm", "scratch/tmp"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	build := exec.Command("go", "build", "-o", filepath.Join(root, "bin")+"/", ".", "./cmd/s3up-slurm")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	for name, body := range guideTools {
		if err := os.WriteFile(filepath.Join(root, "bin", name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	for _, v := range os.Environ() {
		if name, _, _ := strings.Cut(v, "="); strings.HasPrefix(name, "AWS_") || strings.HasPrefix(name, "S3UP_") {
			t.Setenv(name, "") // so that it is put back afterwards
			os.Unsetenv(name)
		}
	}
	t.Setenv("AWS_PROFILE", "my-s3")
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv("SCRATCH", filepath.Join(root, "scratch/tmp"))
	t.Setenv("FAKE_SLURM", filepath.Join(root, "slurm"))
	t.Setenv("PATH", filepath.Join(root, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	return root
}

// guideTools stand in for Slurm and PostgreSQL.  sbatch runs each task of
// the job there and then, or fails the one that $FAKE_SLURM/fail names.
var guideTools = map[string]string{
	"pg_dump": `if [ "$1" = --fail ]; then echo half of it; exit 1; fi
echo "select 1;"`,
	"psql": `grep -q "select 1;"`,

	"sinfo":    `echo "normal 2-00:00:00"`,
	"scontrol": `echo "PartitionName=normal AllowQos=normal QoS=normal MaxTime=2-00:00:00 PreemptMode=OFF State=UP"`,
	"sacctmgr": `echo "normal|||"`,
	"squeue":   ``,
	"sacct": `case " $* " in
*" --allocations "*) cat "$FAKE_SLURM/sacct" ;;
*) cat "$FAKE_SLURM/steps" 2>/dev/null || true ;;
esac`,
	"srun": `name=
while [[ "$1" == --* ]]; do
    case "$1" in --job-name=*) name=${1#*=} ;; esac
    shift
done
"$@"; code=$?
state=COMPLETED; [ $code = 0 ] || state=FAILED
echo "${SLURM_ARRAY_JOB_ID}_$SLURM_ARRAY_TASK_ID.0|$name|$state|$code:0|00:00:01" >> "$FAKE_SLURM/steps"
exit $code`,
	"sbatch": `job=${!#}
opt() { # the option as given, or as the job file has it
    local v
    for a in "${@:2}"; do case "$a" in --$1=*) v=${a#*=} ;; esac; done
    [ -n "$v" ] || v=$(sed -n "s/^#SBATCH --$1=//p" "$job" | head -1)
    echo "$v"
}
id=$(cat "$FAKE_SLURM/next" 2>/dev/null || echo 1000)
echo $((id + 1)) > "$FAKE_SLURM/next"
tasks=$(opt array "$@"); tasks=${tasks%\%*}
after=$(opt dependency "$@"); after=${after##*:}
case "$(opt export "$@")" in *S3UP_*) export "$(opt export "$@" | grep -o 'S3UP_.*')" ;; esac
[[ $tasks == *-* ]] && tasks=$(seq ${tasks%-*} ${tasks#*-})
for n in ${tasks//,/ }; do
    state=COMPLETED code=0
    if [ -n "$after" ] && ! grep -q "^${after}_$n|COMPLETED" "$FAKE_SLURM/sacct"; then
        state=CANCELLED
    elif [ "$(cat "$FAKE_SLURM/fail" 2>/dev/null)" = $n ]; then
        rm "$FAKE_SLURM/fail"; state=NODE_FAIL
    else
        out=$(opt output "$@") err=$(opt error "$@")
        out=${out//%A/$id} err=${err//%A/$id}
        mkdir -p "$FAKE_SLURM/local"
        SLURM_ARRAY_JOB_ID=$id SLURM_JOB_ID=$id SLURM_ARRAY_TASK_ID=$n SLURM_CPUS_PER_TASK=1 \
            L_SCRATCH_JOB="$FAKE_SLURM/local" \
            bash "$job" > "${out//%a/$n}" 2>> "${err//%a/$n}" || { state=FAILED; code=1; }
    fi
    echo "${id}_$n|$state|$code:0|00:00:01|None" >> "$FAKE_SLURM/sacct"
done
echo $id`,
}

// TestSlurmByHand runs the pack array that SLURM.md gives for use without
// s3up-slurm: every shard packs, and one that failed is retried.
func TestSlurmByHand(t *testing.T) {
	for _, tool := range []string{"bash", "go", "find", "python3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
	b, err := os.ReadFile("SLURM.md")
	if err != nil {
		t.Fatal(err)
	}
	_, doc, ok := strings.Cut(string(b), "### A pack array by hand\n")
	doc, _, ok2 := strings.Cut(doc, "### Signals\n")
	if !ok || !ok2 {
		t.Fatal("SLURM.md has no pack array by hand")
	}

	root := newGuideWorld(t, "by-hand")
	work := filepath.Join(root, "work")
	local := strings.NewReplacer(
		"/oak/stanford/groups/mygroup/project", root+"/data/project",
		"-bucket             mygroup", "-bucket by-hand", "-bucket mygroup", "-bucket by-hand",
		"elm", "my-s3", "shard.py 48", "shard.py 3")
	t.Setenv("GROUP_HOME", root)
	run := func(script string) string {
		cmd := exec.Command("bash", "-e", "-o", "pipefail", "-c", script)
		cmd.Dir = work
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return string(out)
	}

	ran := 0
	for _, b := range guideBlocks(doc) {
		text := local.Replace(b.text)
		switch {
		case strings.HasPrefix(text, "#!/usr/bin/env python3"):
			writeFile(t, work, "shard.py", []byte(text))
		case strings.HasPrefix(text, "#!/bin/bash"):
			writeFile(t, work, "pack.job", []byte(text))
		case strings.HasPrefix(text, "$ "):
			writeFile(t, root, "slurm/fail", []byte("2\n"))
			for _, c := range guideCommands(text) {
				run(c)
				ran++
			}
		default: // the verify command
			// 2 failed; 1 has finished, and only -resume accepts that
			run("sbatch --array=1,2 --export=ALL,S3UP_RESUME=1 pack.job")
			for i := range 3 {
				out := run(fmt.Sprintf("shard=%03d\n%s", i+1, text))
				if !strings.Contains(out, "ok\t") {
					t.Errorf("shard %d: %s", i+1, out)
				}
			}
			ran++
		}
	}
	if ran != 5 {
		t.Errorf("ran %d commands", ran)
	}
	sacct, _ := os.ReadFile(filepath.Join(root, "slurm/sacct"))
	if n := strings.Count(string(sacct), "COMPLETED"); n != 4 || strings.Count(string(sacct), "NODE_FAIL") != 1 {
		t.Errorf("the tasks ended\n%s", sacct)
	}
}
