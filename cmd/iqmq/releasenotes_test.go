package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestReleaseNotesStartAtThePreviousRelease: release.yml wrote a release's
// notes from `git describe --match 'v[0-9]*' <tag>^`, the nearest root tag
// behind the release commit. Main's history was rewritten under the v1.1.0 to
// v1.1.3 tags, which stayed on the old commits, so for v1.1.4 describe
// answered v1.0.10 and the notes listed every commit of three releases.
// release/notes.sh reads the previous release from release/manifest.yaml's
// history, which moves with the branch. The history below is that shape: the
// commit that prepared v1.1.3 carries no tag, and a manifest edit that left
// the version alone is not a release.
func TestReleaseNotesStartAtThePreviousRelease(t *testing.T) {
	for _, tool := range []string{"git", "bash"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("no %s: %v", tool, err)
		}
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "release"), 0o750); err != nil {
		t.Fatal(err)
	}
	for _, script := range []string{"notes.sh", "manifest.sh"} {
		b, err := os.ReadFile(filepath.Join(repoRoot(t), "release", script))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "release", script), b, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	run := func(name string, args ...string) string {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	manifest := func(version string, extra ...string) {
		t.Helper()
		body := "train: " + version + "\nmodules:\n" +
			"  - path: .\n    version: " + version + "\n    release: train\n" +
			"  - path: cmd/iqmq\n    version: " + version + "\n    release: train\n"
		for _, path := range extra {
			body += "  - path: " + path + "\n    version: " + version + "\n    release: train\n"
		}
		if err := os.WriteFile(filepath.Join(dir, "release", "manifest.yaml"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(subject string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "log"), []byte(subject+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		run("git", "add", "-A")
		run("git", "commit", "-q", "-m", subject)
	}

	run("git", "init", "-q", "-b", "main")
	manifest("v1.0.10")
	commit("Prepare v1.0.10")
	run("git", "tag", "v1.0.10")
	commit("Fix a")
	manifest("v1.1.3")
	commit("Prepare v1.1.3")
	commit("Fix b")
	manifest("v1.1.3", "x/new")
	commit("Add x/new to the train")
	commit("Fix c")
	manifest("v1.1.4", "x/new", "x/late")
	commit("Prepare v1.1.4")
	run("git", "tag", "v1.1.4")
	run("git", "tag", "cmd/iqmq/v1.1.4")
	run("git", "tag", "x/late/v1.1.4")

	notes := run("bash", "release/notes.sh", "notes", "v1.1.4")
	want := "# Changes in v1.1.4\n\n- Prepare v1.1.4\n- Fix c\n- Add x/new to the train\n- Fix b\n"
	if notes != want {
		t.Errorf("the v1.1.4 notes are\n%s\nwant the commits since v1.1.3 was prepared:\n%s", notes, want)
	}
	if got := run("git", "describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "v1.1.4^"); strings.TrimSpace(got) != "v1.0.10" {
		t.Errorf("the history no longer has the shape the old describe misread: it answers %q", got)
	}
	// x/late joined the train in the release commit, so it has no release of
	// its own before this one: its notes are the train's, not every commit
	// back to the first.
	for tag, wantPrev := range map[string]string{
		"v1.1.4": "v1.1.3", "cmd/iqmq/v1.1.4": "cmd/iqmq/v1.1.3", "x/late/v1.1.4": "v1.1.3",
	} {
		got := strings.Fields(run("bash", "release/notes.sh", "previous", tag))
		if len(got) != 2 || got[0] != wantPrev {
			t.Errorf("notes.sh previous %s = %q, want %s and the commit that prepared it", tag, got, wantPrev)
		}
	}
	late := run("bash", "release/notes.sh", "notes", "x/late/v1.1.4")
	if wantLate := strings.Replace(want, "v1.1.4", "x/late/v1.1.4", 1); late != wantLate {
		t.Errorf("the x/late/v1.1.4 notes are\n%s\nwant the train's:\n%s", late, wantLate)
	}

	wf := workflowBody(t)
	if !strings.Contains(wf, "./release/notes.sh notes") || strings.Contains(wf, "git describe") {
		t.Error("release.yml no longer writes its notes with release/notes.sh, or asks git describe again")
	}
}
