// Package version identifies a build of s3up and its companion tools.
//
// Since Go 1.24 "go build" in a git checkout stamps the main module with a
// version derived from the repository: the tag when the commit is tagged
// and the tree clean ("v1.0.0"), otherwise a pseudo-version carrying the
// commit time and revision, with "+dirty" when there were uncommitted
// changes ("v0.0.0-20261218001507-91644ac47578+dirty").  That is used as-is,
// so no build step has to remember to set anything.
//
// A build made outside a checkout (from a source tarball, or with
// -buildvcs=false) has no such stamp, and can be given one with
//
//	go build -ldflags "-X github.com/stanford-rc/s3up/internal/version.override=v1.0.0"
package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
)

// override, when set at link time, takes precedence over the build stamp.
var override string

// readBuildInfo is debug.ReadBuildInfo, replaceable in tests.
var readBuildInfo = debug.ReadBuildInfo

// String returns the version of this build, or "devel" when it has none.
func String() string {
	if override != "" {
		return override
	}
	info, ok := readBuildInfo()
	if !ok {
		return "devel"
	}
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	// a VCS stamp without a module version, which "go run" and
	// "go test" builds can produce
	var rev string
	var dirty bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if rev == "" {
		return "devel"
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if dirty {
		rev += "+dirty"
	}
	return "devel-" + rev
}

// sdkModules are the dependencies whose versions Report lists, because
// they decide what goes over the wire.
var sdkModules = []string{
	"github.com/aws/aws-sdk-go-v2",
	"github.com/aws/aws-sdk-go-v2/service/s3",
}

// Report renders the version of the named program, the Go toolchain and
// platform, and the AWS SDK modules, one per line, for a -version flag.
func Report(program string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s\n", program, String())
	fmt.Fprintf(&b, "%s %s/%s\n", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	if info, ok := readBuildInfo(); ok {
		for _, want := range sdkModules {
			for _, d := range info.Deps {
				if d.Path == want {
					v := d.Version
					if d.Replace != nil {
						v += " => " + d.Replace.Path
						if d.Replace.Version != "" {
							v += " " + d.Replace.Version
						}
					}
					fmt.Fprintf(&b, "%s %s\n", d.Path, v)
				}
			}
		}
	}
	return b.String()
}
