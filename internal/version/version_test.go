package version

import (
	"runtime/debug"
	"strings"
	"testing"
)

func fakeInfo(t *testing.T, info *debug.BuildInfo) {
	t.Helper()
	saved := readBuildInfo
	t.Cleanup(func() { readBuildInfo = saved })
	readBuildInfo = func() (*debug.BuildInfo, bool) { return info, info != nil }
}

func TestString(t *testing.T) {
	vcs := func(rev, modified string) []debug.BuildSetting {
		return []debug.BuildSetting{
			{Key: "vcs", Value: "git"},
			{Key: "vcs.revision", Value: rev},
			{Key: "vcs.modified", Value: modified},
		}
	}
	const rev = "91644ac475782e0bbb3c948b71c43e5f6c89db9c"

	for _, tc := range []struct {
		name     string
		override string
		info     *debug.BuildInfo
		want     string
	}{
		{"tagged", "", &debug.BuildInfo{Main: debug.Module{Version: "v1.0.0"}}, "v1.0.0"},
		{"pseudo", "", &debug.BuildInfo{Main: debug.Module{
			Version: "v0.0.0-20261218001507-91644ac47578+dirty"}},
			"v0.0.0-20261218001507-91644ac47578+dirty"},
		{"vcs only, clean", "", &debug.BuildInfo{Main: debug.Module{Version: "(devel)"},
			Settings: vcs(rev, "false")}, "devel-91644ac47578"},
		{"vcs only, dirty", "", &debug.BuildInfo{Main: debug.Module{Version: "(devel)"},
			Settings: vcs(rev, "true")}, "devel-91644ac47578+dirty"},
		{"no stamp", "", &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}, "devel"},
		{"no build info", "", nil, "devel"},
		{"override wins", "v9.9.9", &debug.BuildInfo{Main: debug.Module{Version: "v1.0.0"}}, "v9.9.9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeInfo(t, tc.info)
			saved := override
			override = tc.override
			t.Cleanup(func() { override = saved })
			if got := String(); got != tc.want {
				t.Fatalf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestReport(t *testing.T) {
	fakeInfo(t, &debug.BuildInfo{
		Main: debug.Module{Version: "v1.0.0"},
		Deps: []*debug.Module{
			{Path: "github.com/aws/aws-sdk-go-v2", Version: "v1.51.0"},
			{Path: "github.com/aws/aws-sdk-go-v2/service/s3", Version: "v1.119.1",
				Replace: &debug.Module{Path: "../s3fork", Version: ""}},
			{Path: "github.com/unrelated/module", Version: "v0.1.0"},
		},
	})
	got := Report("s3up")
	lines := strings.Split(strings.TrimSuffix(got, "\n"), "\n")
	if len(lines) != 4 || lines[0] != "s3up v1.0.0" || !strings.HasPrefix(lines[1], "go") ||
		lines[2] != "github.com/aws/aws-sdk-go-v2 v1.51.0" ||
		lines[3] != "github.com/aws/aws-sdk-go-v2/service/s3 v1.119.1 => ../s3fork" {
		t.Fatalf("Report:\n%s", got)
	}
}
