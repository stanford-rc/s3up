package main

// How status, list and clean see patch rounds.

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"text/tabwriter"
)

// A roundView is one round with its arrays found.
type roundView struct {
	round        *Round
	subs         []Submission
	pack, verify arrayView
	groups       []groupState
	patches      []shardPatch
	steps        map[string]map[string]map[string]taskState // from stepAccounting
}

// A groupState is one group's pack and verify task.
type groupState struct {
	Number       int
	Shards       int
	Bytes        int64
	Pack, Verify taskState
}

// sessionRounds loads a session's rounds and finds their arrays.
func sessionRounds(dir string, p *Plan, tasks []queuedTask, warn io.Writer) []roundView {
	var out []roundView
	for _, r := range loadRounds(dir, warn) {
		subs, err := LoadSubmissions(r.dir)
		if err != nil && warn != nil {
			fmt.Fprintf(warn, "warning: %v\n", err)
		}
		out = append(out, roundView{
			round:  r,
			subs:   subs,
			pack:   pickArray(kindPack, subs, tasks, patchPackJobName(p, r), r.dir),
			verify: pickArray(kindVerify, subs, tasks, patchVerifyJobName(p, r), r.dir),
		})
	}
	return out
}

// roundIDs are the job IDs of the rounds' arrays.
func roundIDs(rounds []roundView) []string {
	var ids []string
	for _, rv := range rounds {
		ids = append(ids, arrayIDs(rv.pack, rv.verify)...)
	}
	return ids
}

// fillGroups works out each group's tasks, like shardStates.
func (rv *roundView) fillGroups(p *Plan, tasks []queuedTask, acct map[string]map[string]taskState) {
	r := rv.round
	state := func(v arrayView, g PatchGroup) taskState {
		if v.ID == "" {
			return taskState{}
		}
		task := strconv.Itoa(g.Number)
		var s taskState
		for _, t := range tasks {
			if t.Job == v.ID && t.Task == task {
				s = t.taskState
			}
		}
		if s.State == "" {
			s = acct[v.ID][task]
		}
		// a verify is judged on the shards whose patch packed, as
		// "verify -patch" checks only those
		var prefixes, packed []string
		for _, sh := range g.Shards {
			prefixes = append(prefixes, sh.Prefix)
		}
		for _, sp := range rv.patches {
			if sp.Group == g.Number && sp.Packed {
				packed = append(packed, sp.Prefix)
			}
		}
		if v.Kind == kindVerify && len(packed) > 0 {
			prefixes = packed
		}
		path := filepath.Join(r.dir, logsDir, fmt.Sprintf("%s-%s_%d.out", v.Kind, v.ID, g.Number))
		s.Log, s.Skipped, s.Members = groupVerdict(path, v.Kind, p.Bucket, prefixes)
		s.NoLog = noLog(path)
		return s
	}
	rv.patches = shardPatches(r, rv.pack.ID, p.Bucket)
	rv.groups = nil
	for _, g := range r.Groups {
		ps, vs := state(rv.pack, g), state(rv.verify, g)
		if rec := rv.verify.Record; rec != nil && rec.After == rv.pack.ID &&
			strings.HasPrefix(vs.State, "CANCELLED") && packFailed(ps) {
			vs.Reason = "pack task failed"
		}
		rv.groups = append(rv.groups, groupState{
			Number: g.Number, Shards: len(g.Shards), Bytes: g.Bytes(), Pack: ps, Verify: vs,
		})
	}
}

// groupVerdict reads a group task's log, which holds one s3up run per
// shard, for each run's closing line.  It gives the same words logVerdict
// does for a single run, the inputs the group's runs skipped, and the
// members they packed.  A group is packed only when every one of its runs
// says so.
func groupVerdict(path, kind, bucket string, prefixes []string) (verdict string, skipped, members int) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", 0, 0
	}
	s := string(b)
	switch kind {
	case kindPack:
		var incomplete, missing, skips bool
		for _, prefix := range prefixes {
			run := regexp.QuoteMeta(bucket + "/" + prefix)
			m := regexp.MustCompile(`pack run ` + run +
				` (complete|is complete, but some inputs could not be read): \d+ volumes, (\d+) members, (\d+) skipped`).
				FindStringSubmatch(s)
			switch {
			case m != nil:
				n, _ := strconv.Atoi(m[2])
				k, _ := strconv.Atoi(m[3])
				members += n
				skipped += k
				skips = skips || m[1] != "complete"
			case strings.Contains(s, "pack run "+bucket+"/"+prefix+" is incomplete"):
				incomplete = true
			default:
				missing = true
			}
		}
		switch {
		case incomplete:
			return "pack incomplete", 0, members
		case missing:
			// a run that never closed: killed partway, or refused
			// before it started, which Slurm's state tells apart
			return "", 0, members
		case skips:
			return "packed, skipped inputs", skipped, members
		}
		return "packed", skipped, members
	case kindVerify:
		for _, prefix := range prefixes {
			if !regexp.MustCompile(`verified \d+ members in \d+ volumes of ` +
				regexp.QuoteMeta(bucket+"/"+prefix) + `(?:\n|$)`).MatchString(s) {
				if s != "" {
					return "no verified line", 0, 0
				}
				return "", 0, 0
			}
		}
		return "verified", 0, 0
	}
	return "", 0, 0
}

// A shardPatch is one shard of a round: whether its patch run packed, as
// the round's pack log tells it, and whether a verify of the round has
// checked it, as any of the round's verify logs tells it.
type shardPatch struct {
	Group, Shard    int
	Prefix          string
	Packed, Checked bool
}

// shardPatches reads a round's logs for each of its shards' patches.
// packID is the round's pack array, empty if it was never submitted.
func shardPatches(r *Round, packID, bucket string) []shardPatch {
	entries, _ := os.ReadDir(filepath.Join(r.dir, logsDir))
	var out []shardPatch
	for _, g := range r.Groups {
		var pack, checks []byte
		if packID != "" {
			pack, _ = os.ReadFile(filepath.Join(r.dir, logsDir, fmt.Sprintf("%s-%s_%d.out", kindPack, packID, g.Number)))
		}
		suffix := fmt.Sprintf("_%d.out", g.Number)
		for _, e := range entries {
			if name := e.Name(); strings.HasPrefix(name, kindVerify+"-") && strings.HasSuffix(name, suffix) {
				b, _ := os.ReadFile(filepath.Join(r.dir, logsDir, name))
				checks = append(append(checks, b...), '\n')
			}
		}
		for _, sh := range g.Shards {
			run := regexp.QuoteMeta(bucket + "/" + sh.Prefix)
			out = append(out, shardPatch{
				Group: g.Number, Shard: sh.Shard, Prefix: sh.Prefix,
				Packed: regexp.MustCompile(`pack run ` + run +
					` (complete|is complete, but some inputs could not be read): `).Match(pack),
				Checked: regexp.MustCompile(`verified \d+ members in \d+ volumes of ` + run + `\n`).Match(checks),
			})
		}
	}
	return out
}

// unchecked are the shards of a round whose patch packed but which no
// verify has checked.
func (rv roundView) unchecked() []int {
	var out []int
	for _, sp := range rv.patches {
		if sp.Packed && !sp.Checked {
			out = append(out, sp.Shard)
		}
	}
	return out
}

// grouped reports whether any group of the round holds more than one
// shard, when a row per group does not say how each shard fared.
func (rv roundView) grouped() bool {
	for _, g := range rv.groups {
		if g.Shards > 1 {
			return true
		}
	}
	return false
}

// shardSteps says how one shard's patch fared in its group's pack and
// verify tasks: by its job step, which sacct names after the shard, or
// else by the round's logs.  The verify step is the newest of any verify
// array, since "verify -patch" may check only some shards.  A shard with
// neither, whose group's task has finished, was never started: the task
// stopped before reaching it.
func (rv roundView) shardSteps(sp shardPatch) (pack, verify string) {
	name := fmt.Sprintf("shard-%03d", sp.Shard)
	task := strconv.Itoa(sp.Group)
	var g groupState
	for _, gs := range rv.groups {
		if gs.Number == sp.Group {
			g = gs
		}
	}
	cell := func(ids []string, logged bool, word string, gt taskState, kind string) string {
		for _, id := range ids {
			if st, ok := rv.steps[id][task][name]; ok {
				return st.line()
			}
		}
		switch o := classify(gt, kind); {
		case logged:
			return word + " (log only)"
		case len(ids) == 0, o == outcomeQueued, o == outcomeRunning:
			return "-"
		}
		return "never started"
	}
	var verifyIDs []string
	if rv.verify.ID != "" {
		verifyIDs = append(verifyIDs, rv.verify.ID)
		verifyIDs = append(verifyIDs, rv.verify.Earlier...)
	}
	var packIDs []string
	if rv.pack.ID != "" {
		packIDs = []string{rv.pack.ID}
	}
	return cell(packIDs, sp.Packed, "packed", g.Pack, kindPack),
		cell(verifyIDs, sp.Checked, "verified", g.Verify, kindVerify)
}

// roundBusy reports whether any of a round's tasks is queued or running.
func roundBusy(rv roundView) bool {
	for _, g := range rv.groups {
		for _, o := range []outcome{classify(g.Pack, kindPack), classify(g.Verify, kindVerify)} {
			if o == outcomeQueued || o == outcomeRunning {
				return true
			}
		}
	}
	return false
}

// shardList names shards as status and list do: "shard 001", or
// "shards 001, 003".
func shardList(shards []int) string {
	var names []string
	for _, n := range shards {
		names = append(names, fmt.Sprintf("%03d", n))
	}
	if len(names) == 1 {
		return "shard " + names[0]
	}
	return "shards " + strings.Join(names, ", ")
}

// uncheckedStage says which rounds hold patches no verify has checked,
// such as those a cancelled round packed before its verify could run:
// "patch 1 shard 001 not verified", or "verifying patch 1" while that
// round has a verify in hand.  It is empty when every patch that packed
// has been checked.
func uncheckedStage(rounds []roundView) string {
	var parts []string
	for _, rv := range rounds {
		u := rv.unchecked()
		switch {
		case len(u) == 0:
		case roundBusy(rv):
			parts = append(parts, fmt.Sprintf("verifying patch %d", rv.round.Number))
		default:
			parts = append(parts, fmt.Sprintf("patch %d %s not verified", rv.round.Number, shardList(u)))
		}
	}
	return strings.Join(parts, "; ")
}

// roundStage is where one round stands, or "patched" once every group has
// packed and verified.
func roundStage(rv roundView) string {
	n := rv.round.Number
	if rv.pack.ID == "" {
		return fmt.Sprintf("patch %d prepped", n)
	}
	var ps, vs []taskState
	for _, g := range rv.groups {
		ps = append(ps, g.Pack)
		vs = append(vs, g.Verify)
	}
	if s := arrayStageNamed(kindPack, ps, patchPackStage(n)); s != "" {
		return s
	}
	if rv.verify.ID == "" {
		return fmt.Sprintf("patch %d packed, not verified", n)
	}
	if s := arrayStageNamed(kindVerify, vs, patchVerifyStage(n)); s != "" {
		return s
	}
	return "patched"
}

func patchPackStage(n int) stageNames {
	return stageNames{
		queued:    fmt.Sprintf("patch %d queued", n),
		active:    fmt.Sprintf("patching %d", n),
		failed:    fmt.Sprintf("patch %d failed", n),
		cancelled: fmt.Sprintf("patch %d cancelled", n),
		unknown:   fmt.Sprintf("patch %d unknown", n),
		unit:      "groups",
	}
}

func patchVerifyStage(n int) stageNames {
	return stageNames{
		queued:    fmt.Sprintf("patch %d verify queued", n),
		active:    fmt.Sprintf("verifying patch %d", n),
		failed:    fmt.Sprintf("patch %d verify failed", n),
		cancelled: fmt.Sprintf("patch %d verify cancelled", n),
		unknown:   fmt.Sprintf("patch %d verify unknown", n),
		unit:      "groups",
	}
}

// remainingHoles is how many of the first pass's skipped inputs no patch
// has supplied yet, as the logs tell it: what the shards skipped, less
// what the rounds' runs packed.  A patch member is always one of a
// shard's holes, so the two can be subtracted.
func remainingHoles(baseSkipped int, rounds []roundView) int {
	n := baseSkipped
	for _, rv := range rounds {
		for _, g := range rv.groups {
			n -= g.Pack.Members
		}
	}
	return max(n, 0)
}

// withRounds turns the first pass's stage into the session's, once it has
// rounds.  While the newest round has work to do, its stage follows the
// first pass's.  Once it has verified, any patch an earlier round packed
// but never checked is named instead; with none, on a verified first pass,
// the session is "verified (patched)", with what still has not been
// supplied.
func withRounds(base string, baseSkipped int, rounds []roundView) string {
	if len(rounds) == 0 {
		return base
	}
	rs := roundStage(rounds[len(rounds)-1])
	if rs != "patched" {
		return base + "; " + rs
	}
	if u := uncheckedStage(rounds); u != "" {
		return base + "; " + u
	}
	holes := ""
	if n := remainingHoles(baseSkipped, rounds); n > 0 {
		holes = fmt.Sprintf(", %d skipped", n)
	}
	if isVerified(base) {
		return "verified (patched)" + holes
	}
	return fmt.Sprintf("%s; patch %d verified%s", base, rounds[len(rounds)-1].round.Number, holes)
}

// roundActive reports whether anything of a round is still in the queue.
func roundActive(rv roundView, tasks []queuedTask) bool {
	for _, g := range rv.groups {
		for _, o := range []outcome{classify(g.Pack, kindPack), classify(g.Verify, kindVerify)} {
			if o == outcomeQueued || o == outcomeRunning {
				return true
			}
		}
	}
	ids := map[string]bool{}
	for _, v := range []arrayView{rv.pack, rv.verify} {
		for _, id := range append([]string{v.ID}, v.Earlier...) {
			if id != "" {
				ids[id] = true
			}
		}
	}
	for _, t := range tasks {
		if ids[t.Job] {
			return true
		}
	}
	return false
}

// statusRounds prints a section per round.
func statusRounds(w io.Writer, p *Plan, rounds []roundView) {
	for _, rv := range rounds {
		r := rv.round
		fmt.Fprintf(w, "\nPatch %d:      %d files, %s, to %d shards in %d groups (%s)\n",
			r.Number, r.Files(), ByteSize(r.Bytes()), r.Shards(), len(r.Groups), r.dir)
		if n := r.LeftOut.Total(); n > 0 {
			fmt.Fprintf(w, "%-14s%d files (%s)\n", "Left out:", n, filepath.Join(r.dir, leftOutList))
		}
		for _, v := range []arrayView{rv.pack, rv.verify} {
			fmt.Fprintf(w, "%-14s%s\n", strings.ToUpper(v.Kind[:1])+v.Kind[1:]+" array:", describeArray(v))
		}
		if rv.pack.ID == "" {
			fmt.Fprintf(w, "\nSubmit it with:  s3up-slurm submit -then-verify %s\n", p.Label)
			continue
		}
		fmt.Fprintln(w)
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "Group\tShards\tSize\tPack\tVerify")
		for _, g := range rv.groups {
			fmt.Fprintf(tw, "%03d\t%d\t%s\t%s\t%s\n", g.Number, g.Shards, ByteSize(g.Bytes), g.Pack.line(), g.Verify.line())
		}
		tw.Flush()
		if rv.grouped() {
			fmt.Fprintln(w)
			tw = tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "Shard\tGroup\tPack\tVerify")
			for _, sp := range rv.patches {
				pack, verify := rv.shardSteps(sp)
				fmt.Fprintf(tw, "%03d\t%03d\t%s\t%s\n", sp.Shard, sp.Group, pack, verify)
			}
			tw.Flush()
		}
		if rv.verify.ID == "" {
			fmt.Fprintf(w, "\nVerify it with:  s3up-slurm verify -patch %d %s\n", r.Number, p.Label)
		} else if u := rv.unchecked(); len(u) > 0 && !roundBusy(rv) {
			fmt.Fprintf(w, "\nNot verified:  %s, whose patch packed, but no verify has checked it\n", shardList(u))
			fmt.Fprintf(w, "Verify with:   s3up-slurm verify -patch %d %s\n", r.Number, p.Label)
		}
	}
}
