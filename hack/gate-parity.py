"""Hold `.github/workflows/ci.yml`'s `gate` job to the jobs it must aggregate,
and hold its skip waiver to the condition that justifies it.

`gate` is the job a branch-protection rule keys on and its verdict is drawn
from `needs`. A job that is not in `needs` can go red while `gate` reports
success, and the pull request merges. That is what happened: `needs` named
nine of the eleven jobs, and the two it omitted were `generated`
(generate-check, suites-check, docs-check, security-check,
security-check-selftest) and
`test-arm64`.

`hack/ci-parity.sh`'s first two rules ask whether the workflow RUNS a check.
This asks whether a FAILURE of that check can fail the workflow. Both have to
hold and neither implies the other -- the omitted `generated` job ran every one
of its seven targets on every pull request, which is what made the gap
invisible (assumption C08.9).

Five things decide that, and all five are held here (assumption C08.11):

1. **Reachability**, but only through edges that PROPAGATE a failure. A
   `needs` edge stops a consumer only when the consumer is skipped by that
   failure. GitHub drops a job's implicit `success()` prerequisite the moment
   its `if:` names any status check function, so a consumer carrying
   `always()`, `!cancelled()`, `failure()` or the long-hand
   `success() || failure()` RUNS on a failed prerequisite and reports its own
   success -- and the prerequisite's failure stops there. A consumer whose
   `if:` names no status function (`github.event_name == 'push'`, or plain
   `success()`) still requires its `needs` to have succeeded, so it does
   propagate. The one exception is an AGGREGATOR: a job that runs
   `hack/ci-gate-verify.sh` over `${{ toJSON(needs) }}` reads the results it
   was handed and goes red for them, which is precisely what `gate` does, so a
   second such job is a legitimate shape and not a hole.
2. **The gate's own `if:`**, which has to be `always()`. It is the line that
   makes the required check REPORT at all: without it GitHub skips `gate` as
   soon as a needed job fails, and a skipped required check does not block a
   merge. That is the same end state as the nine-of-eleven `needs` list, one
   line wide.
3. **The verdict**: the gate has to have a STEP whose `run:` is
   `hack/ci-gate-verify.sh`, which has a self-test, rather than an expression
   nobody has watched fail. Bound to a `run:` value and not to a substring of
   the job's text, because a commented-out `#  run: ./hack/ci-gate-verify.sh`
   beside an inline `jq` satisfied the substring and gated nothing.
4. **`NEEDS`** has to be `${{ toJSON(needs) }}`. A hardcoded map passes every
   other rule here and every row of the verdict's own self-test.
5. **`MAY_SKIP`**, which is what decides whether a SKIPPED job counts as
   success. A name in that list is a waiver, and this repository's standard for
   a waiver is that it is exact. So the list must be exactly the set recorded
   below; each name must be a job of the file; each must carry the `if:`
   expression recorded beside it, so that changing the reason forces the waiver
   to be re-justified; and each must have NO `needs:`, because a job skipped by
   a failed prerequisite is marked `skipped` too and would be accepted as the
   declared skip. Without this, widening `MAY_SKIP` to every job -- one word --
   turns the required gate into a rubber stamp with every check still green.

A sixth rule is about the gate's jobs rather than the gate's wiring:

6. **No job the gate covers may carry job-level `continue-on-error: true`.**
   Whether `needs.<job>.result` reports `success` or `failure` for such a job is
   NOT established here -- nothing in this repository has a `needs` edge onto one,
   so there is no observation to read, and `fix/nightly-plumbing` was right to
   decline the rule on those grounds. What settles it is that both answers are
   wrong in the same place: if `result` is `success` the gate reports green over a
   red job, which is C08.9 restored one word wide; if it is `failure` then
   `continue-on-error` does nothing on that job and is text telling a reader the
   opposite of what the gate does. A rule that holds on the disjunction needs
   neither measurement. What IS measured: soak.yml's `upcoming-compat` carries
   job-level `continue-on-error: true` and the jobs API reports
   `conclusion: failure` for it, so the flag does not rewrite the job's own
   conclusion (assumption C11.6). STEP-level `continue-on-error` is untouched by
   this rule -- bench.yml pairs it with a re-raising step on purpose, and one of
   the CLEAN shapes below holds that open.

FOUR MORE rules apply to EVERY workflow rather than to ci.yml's gate, and
`hygiene()` is where they live:

- **Every job declares `timeout-minutes`.** Without it a job inherits GitHub's
  default of SIX HOURS, so a hung `go test` holds a runner for a working day and
  the run reports nothing a reader can act on. ci.yml had thirteen jobs and not
  one bound.
- **Every workflow declares `concurrency:`**, with a group that is not a constant
  (or every run of the workflow shares one group regardless of branch) and not
  keyed on `github.run_id` (which makes the group unique per run, so the
  declaration is a no-op and satisfies this rule while doing nothing), and with
  `cancel-in-progress` spelled out. The DIRECTION is deliberately not a rule:
  whether a superseded run may be cancelled depends on whether the run records
  something no later run reproduces, which no lint can read. Its PRESENCE is a
  rule, so the direction is always a decision somebody made rather than the
  default nobody chose. A group that names only contexts the same for every run
  (`github.workflow`) is a constant too, and so, in a pull_request_target
  workflow, is one keyed on `github.ref` or `github.base_ref`, which there are
  the base branch for every pull request.
- **Every job is on a runner its triggers allow.** The self-hosted pool takes
  pushes to main of MOVED_WORKFLOWS only, so a job there uses the routing
  expression that sends that one event to the pool, and a job of any other
  workflow uses a GitHub-hosted runner. No job anywhere names the `private`
  label.
- **A concurrency group shared by every ref queues its runs**, the workflow's
  or a job's, with `cancel-in-progress: false` and `queue: max`. Shared means
  that for some event no part of the group names a per-ref context: a constant,
  `github.event_name`, or an expression that falls back to a string literal.
  With the default `queue: single` GitHub cancels the waiting run when the next
  one arrives, which is how a docs push to main dropped a release tag's pending
  docs deploy. And `queue: max` is never beside a `cancel-in-progress` that can
  be true, which GitHub refuses.

More ask what a workflow's files leave out, and apply where the shape is:

- **A benchmark dashboard pushed to gh-pages lives outside mike's
  directories and keeps a bounded number of runs.** github-action-benchmark's
  default, dev/bench, is inside the `dev` version docs.yml's mike replaces
  whole on every deploy from main, so each docs push deleted the dashboard and
  its history; kept, with no `max-items-in-chart`, its data.js grows until
  GitHub refuses the push.
- **integration.yml's INTEGRATION_PATHS matches the files that run the
  suites** (INTEGRATION_RUNNER), which no Go package depends on, so a pull
  request changing only the runner ran none.
- **ClusterFuzzLite's run_fuzzers gets its `github-token`, and its job
  `actions: read`, except in a job CFLITE_TOKENLESS names, which gets
  neither.** The action requires the input and does not enforce it; without
  it every API call answers 401, so no pull-request run read back the corpus
  the batch run uploads. The nightly batch job on main is the exception: with
  a token it would download and untar artifacts any pull-request run can
  upload.
- **run_fuzzers names the `language:` its job's build_fuzzers built.** Each
  action defaults to c++, and run_fuzzers reads crashes and coverage by it.
- **SARIF a job asks for is uploaded, and `security-events: write` is granted
  only to a job that uploads SARIF.** run_fuzzers only writes the file.
- **A pull-request `paths:` filter of a workflow building ClusterFuzzLite's
  fuzzers reaches go.mod and .clusterfuzzlite/** (CFLITE_INPUTS): build.sh
  builds with go.mod's toolchain, so a go.mod-only change can break it.

`--labels` asks three things. The `perf-critical` globs of .github/labeler.yml,
which bench.yml's pull-request gate matches the change against, reach every
path hack/perf-critical.txt names. They reach every path `make
gate-if-touched` gates (the code the `pr` gate measures, budgets.yaml and the
gate's own code), given as a file of paths. And bench.yml's `gate` job decides from
the change (a step running `--touched`) and not from a label in its `if:`:
labeler.yml applies `perf-critical` with the GITHUB_TOKEN, and GitHub starts
no run for an event that token caused, so a gate keyed on the label never ran
on a pull request's first revision.

`--touched <labeler.yml>` is the one mode that is not a lint: it reads changed
paths on stdin and prints those the `perf-critical` globs match, for bench.yml
to decide whether to gate. It exits 1 when the label cannot be read, so the
gate fails closed rather than skipping.

`NEEDS` and `MAY_SKIP` are read from the STEP that runs the verdict, and a key
set in more than one place inside `gate` is a problem in itself. GitHub resolves
a step's `env:` over the job's, so while this file returned the FIRST matching
line in the job, a decoy job-level `MAY_SKIP: test-arm64` satisfied the rule
while the step handed the verdict all eleven jobs -- the round-1 rubber stamp,
restored, two lines wide and green.

Read by hack/ci-parity.sh, which `make ci` runs. Prints one line per problem
and nothing when there is none, and ALWAYS exits 0 -- the caller owns the
verdict, as it does for hack/aggregate-parity.py.

That is not a style choice. `ci-parity.sh` runs under `set -e` and reads this
through `problems="$(python3 hack/gate-parity.py "$wf")"`; a non-zero exit
there fails the assignment, `set -e` ends the script before the lines are
printed, and the check reports nothing while looking like it ran. It did
exactly that on the first draft.

`--selftest` mutates a copy of the real workflow in memory, once per rule, and
fails when a mutation does not produce the problem it is supposed to. It needs
no network, no runner and no Go.

The workflow is parsed here rather than with PyYAML, which this repository
depends on nowhere else and which would be a new undeclared dependency on the
`make ci` path. The parser understands the shapes `actionlint` allows in this
file and REPORTS rather than shrugs when it cannot find what it expects, so a
parser that stops understanding the file is a failure and not a silent pass.
"""

import json
import os
import re
import subprocess
import sys

GATE = "gate"

# The expression the gate must pass to the verdict. A literal map here would
# satisfy every other rule in this file and every row of ci-gate-verify.sh's
# own self-test, while gating nothing.
NEEDS_EXPR = "${{ toJSON(needs) }}"

# The script that IS the verdict, matched against a step's `run:` value.
VERDICT = "ci-gate-verify.sh"

# The gate's own condition. `always()` is what makes the gate run -- and so
# REPORT -- when a job it needs has failed. Anything else leaves GitHub skipping
# the gate on the first failure, and a skipped required check does not block a
# merge: the whole mechanism goes inert without the required check ever going
# red, which is the failure mode this file exists to make impossible.
GATE_IF = "always()"

# The skip waiver, as a PAIR: the job, and the condition that is the whole
# reason it may be skipped. `test-arm64` runs on a public fork and never here,
# so on this repository the waiver is the only thing keeping the gate green --
# and the condition is the only thing that makes the waiver honest.
MAY_SKIP_CONDITIONS = {
    "test-arm64": "${{ !github.event.repository.private }}",
}

# Jobs that deliberately sit outside the gate, and why. A waiver is exact: an
# unlisted job and a listed job that no longer exists both fail.
WAIVERS = {
    GATE: "the aggregate itself; a job cannot be its own prerequisite",
}

# An `if:` naming any of these runs its job even when a prerequisite failed, so
# an edge into it does not carry a failure to the gate. `failure(` covers both
# `${{ failure() }}` and `${{ success() || failure() }}`, the documented
# long-hand for `!cancelled()`; a report job written that way runs on BOTH
# outcomes and reports success in both, which is the quietest shape of this
# defect. `success(` is deliberately NOT here: `if: ${{ success() }}` on its own
# still requires every `needs` to have succeeded, so it propagates, and listing
# it would reject a job that gates correctly.
NON_PROPAGATING = ("always(", "cancelled(", "failure(")

# A job key line may carry a trailing comment: `  probejob: # split out`. It is
# legal YAML, actionlint accepts it, and while this regex ended at the colon the
# job was never recorded and never asked about -- one un-parsed job out of
# thirteen is exactly the shape that made C08.9 invisible for as long as it
# lasted. JOB_KEY_LINE_RE is the backstop that does not depend on this regex
# being right: it counts job key lines however they are spelled, so a job this
# parser cannot read is reported rather than silently dropped.
JOB_RE = re.compile(r"^  ([A-Za-z0-9_][A-Za-z0-9_-]*):[ \t]*(#.*)?$")
JOB_KEY_LINE_RE = re.compile(r"^  [^\s#][^:]*:")
KEY_RE = re.compile(r"^    ([A-Za-z0-9_-]+):[ \t]*(.*)$")
# The workflow-level `concurrency:` key, anchored at column 0 so a JOB-level
# `concurrency:` (four spaces) cannot satisfy the workflow-level rule, and its
# two-space children.
CONCURRENCY_RE = re.compile(r"^concurrency:[ \t]*(.*)$")
TOP_SUB_RE = re.compile(r"^  ([A-Za-z0-9_-]+):[ \t]*(.*)$")
# A JOB-level `concurrency:` and its six-space children.
JOB_CONCURRENCY_RE = re.compile(r"^    concurrency:[ \t]*(.*)$")
JOB_SUB_RE = re.compile(r"^      ([A-Za-z0-9_-]+):[ \t]*(.*)$")
STEPS_RE = re.compile(r"^    steps:[ \t]*(#.*)?$")
STEP_RE = re.compile(r"^      - ")
# `uses: actions/setup-go@<sha>` at any step indent, and that step's own
# `cache:` input. The second deliberately does NOT match
# `cache-dependency-path:`, which is a different input and is ignored
# outright once `cache` is false.
SETUP_GO_RE = re.compile(r"uses:\s*actions/setup-go@")
SETUP_GO_CACHE_RE = re.compile(r"^\s+cache:\s*(.*)$")
RUN_RE = re.compile(r"^[ \t]+(?:-[ \t]+)?run:[ \t]*(.*)$")
COMMENT_RE = re.compile(r"^[ \t]*#")
ITEM_RE = re.compile(r"^      - (.+?)[ \t]*$")
ENV_RE = re.compile(r"^[ \t]+([A-Z_][A-Z0-9_]*):[ \t]*(.*)$")
EXPR_RE = re.compile(r"^\$\{\{(.*)\}\}$")
STEP_WITH_RE = re.compile(r"^\s+([A-Za-z0-9_-]+):[ \t]*(.*)$")
BENCHMARK_ACTION_RE = re.compile(r"uses:\s*benchmark-action/github-action-benchmark@")
CFLITE_BUILD_RE = re.compile(r"uses:\s*google/clusterfuzzlite/actions/build_fuzzers@")
CFLITE_RUN_RE = re.compile(r"uses:\s*google/clusterfuzzlite/actions/run_fuzzers@")
# The two steps that use a job's `security-events: write`: they upload SARIF
# to code scanning.
SARIF_UPLOAD_RE = re.compile(r"uses:\s*github/codeql-action/(?:upload-sarif|analyze)@")
PERMISSIONS_RE = re.compile(r"^( *)permissions:[ \t]*(.*)$")

# The files besides Go source that decide what ClusterFuzzLite builds, which a
# pull-request `paths:` filter of a workflow running build_fuzzers has to
# match. build.sh fetches and builds with the toolchain go.mod's `go` line
# names, and its testing.TB overlay depends on that Go's method set, so a
# floor bump in go.mod alone can break every fuzzer build.
CFLITE_INPUTS = (
    "go.mod",
    ".clusterfuzzlite/build.sh",
    ".clusterfuzzlite/Dockerfile",
    ".clusterfuzzlite/skip.txt",
)

# The jobs whose run_fuzzers must have NO token and no `actions: read`, and
# why. Every other run_fuzzers step must have both. An entry that names no job
# running run_fuzzers is a problem, so the list cannot outlive its job.
CFLITE_TOKENLESS = {
    "cflite_batch.yml:batch-fuzz": (
        "it runs on main, and with a token run_fuzzers would take the newest cifuzz-corpus-* artifact of "
        "any run, pull-request runs included, and untar it with no path check; it fuzzes from scratch "
        "each night instead, and still uploads the corpus pull-request runs start from"
    ),
}

# github-action-benchmark's `benchmark-data-dir-path` when a step sets none.
BENCHMARK_DEFAULT_DIR = "dev/bench"

# The directories docs.yml's `mike deploy` writes on gh-pages, each replaced
# whole by a deploy of it: `dev` (main), `latest` (the alias) and one per `v*`
# tag.
MIKE_DIR_RE = re.compile(r"^(?:dev|latest|v[0-9][^/]*)(?:/|$)")

# The files that run integration.yml's conformance suites, which its
# INTEGRATION_PATHS has to match: no Go package depends on them, so the
# `go list -deps` recipe that gives the rest of the expression never names
# them. The Makefile's targets run hack/conformance.sh, which evaluates
# hack/cpucap.sh; tools/suites builds the suite matrix and resolves each
# suite's pattern, tags and timeout; and the workflow carries the run's env.
INTEGRATION_RUNNER = (
    "Makefile",
    "hack/conformance.sh",
    "hack/cpucap.sh",
    "tools/suites/main.go",
    ".github/workflows/integration.yml",
)

# The name half of oss-fuzz's infra/utils.py is_fuzz_target_local, which
# ClusterFuzzLite's run_fuzzers lists the build's out directory with:
#
#   filename, file_extension = os.path.splitext(os.path.basename(file_path))
#   if not VALID_TARGET_NAME_REGEX.match(filename): return False
#   if file_extension not in ALLOWED_FUZZ_TARGET_EXTENSIONS: return False
#
# `--cflite-names` runs .clusterfuzzlite/build.sh's naming line through bash
# for one target of each shape build.sh builds and asks the same two
# questions with the same os.path.splitext. Every name used to start
# "github.com_", which splitext reads as "github" and the extension
# ".com_iqhive_...", so every nightly built every fuzzer and fuzzed none.
OSSFUZZ_TARGET_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
OSSFUZZ_TARGET_EXTENSIONS = ("", ".exe")
CFLITE_NAMING_RE = re.compile(r'^\s*fuzzer="')
CFLITE_SAMPLE_TARGETS = (
    ("github.com/iqhive/iqmq", "FuzzErrorMapping"),
    ("github.com/iqhive/iqmq/dsn", "FuzzDSNParse"),
    ("github.com/iqhive/iqmq/internal/engine", "FuzzEngineCloseRace"),
)


def parse(text):
    """Return ({job: {...}}, job-key-line count).

    Each job carries `if`, `needs`, `lines` (every line of the job), `job_lines`
    (the job's own keys, i.e. everything outside `steps:`) and `steps` (one list
    of lines per step). The split matters because GitHub resolves a step's
    `env:` over the job's, so a rule about the value a STEP receives cannot be
    answered by the first matching line in the job.

    The second return value is how many job key lines the file has, counted
    without the job regex. A parser that loses a job has to say so, and
    comparing the two counts is the one check here that does not assume the
    regex above understood the file.
    """
    lines = text.splitlines()
    try:
        start = lines.index("jobs:") + 1
    except ValueError:
        return {}, 0
    jobs, name = {}, None
    key_lines = 0
    in_steps = False
    i = start
    while i < len(lines):
        line = lines[i]
        if line and not line.startswith(" ") and not line.startswith("#"):
            break  # a new top-level key; `jobs:` has ended
        m = JOB_RE.match(line)
        if m:
            name = m.group(1)
            jobs[name] = {
                "if": None,
                "needs": [],
                "lines": [],
                "job_lines": [],
                "steps": [],
                # `timeout` and `continue_on_error` are read at the JOB's own
                # indent (KEY_RE is four spaces), which is the whole distinction
                # a step-level `continue-on-error:` turns on: bench.yml's
                # deferred-failure pair is legitimate and sits two levels deeper.
                "timeout": None,
                "continue_on_error": None,
                "runs_on": None,
            }
            key_lines += 1
            in_steps = False
            i += 1
            continue
        if JOB_KEY_LINE_RE.match(line):
            key_lines += 1  # a job key line this parser could not read
        if name is None:
            i += 1
            continue
        jobs[name]["lines"].append(line)
        km = KEY_RE.match(line)
        if km is None and in_steps:
            if STEP_RE.match(line):
                jobs[name]["steps"].append([])
            if jobs[name]["steps"]:
                jobs[name]["steps"][-1].append(line)
        elif km is None:
            jobs[name]["job_lines"].append(line)
        if km:
            in_steps = STEPS_RE.match(line) is not None
            if not in_steps:
                jobs[name]["job_lines"].append(line)
            key, rest = km.group(1), km.group(2).strip()
            if key == "if":
                jobs[name]["if"] = rest
            elif key == "timeout-minutes":
                jobs[name]["timeout"] = rest
            elif key == "continue-on-error":
                jobs[name]["continue_on_error"] = rest
            elif key == "runs-on":
                jobs[name]["runs_on"] = rest
            elif key == "needs":
                if rest.startswith("["):
                    inner = rest[1: rest.rindex("]")] if "]" in rest else rest[1:]
                    jobs[name]["needs"] = [p.strip() for p in inner.split(",") if p.strip()]
                elif rest:
                    jobs[name]["needs"] = [rest]
                else:
                    j = i + 1
                    while j < len(lines):
                        im = ITEM_RE.match(lines[j])
                        if not im:
                            break
                        jobs[name]["needs"].append(im.group(1).strip())
                        jobs[name]["lines"].append(lines[j])
                        jobs[name]["job_lines"].append(lines[j])
                        j += 1
                    i = j - 1
        i += 1
    return jobs, key_lines


def unwrap(expr):
    """`${{ x }}` and `x` are the same expression to the runner."""
    e = (expr or "").strip()
    m = EXPR_RE.match(e)
    return m.group(1).strip() if m else e


def strip_comment(value):
    """A YAML scalar with its trailing `#` comment removed.

    Quote-aware, because a `run:` line may legitimately contain a `#`. Without
    this, `run: jq -e . <<< "$NEEDS"  # was: ./hack/ci-gate-verify.sh` reads as
    a step that runs the verdict.
    """
    out, quote = [], None
    for c in value:
        if quote:
            out.append(c)
            if c == quote:
                quote = None
        elif c in "'\"":
            quote = c
            out.append(c)
        elif c == "#" and (not out or out[-1] in " \t"):
            break
        else:
            out.append(c)
    return "".join(out).strip()


def verdict_step(job):
    """The job's step that RUNS the verdict script, or None.

    A step and not the job, because the env the runner hands the verdict is
    that step's; a `run:` value and not a substring of the job's text, because
    a comment naming the script is not a step that runs it.
    """
    for step in job.get("steps", []):
        for line in step:
            if COMMENT_RE.match(line):
                continue
            m = RUN_RE.match(line)
            if m and VERDICT in strip_comment(m.group(1)):
                return step
    return None


def propagates(jobs, name):
    """Does a failure of a prerequisite of `name` stop `name` succeeding?

    Only when `name` is skipped by that failure, or examines it itself. A job
    whose `if:` names a status check function this file calls NON_PROPAGATING
    runs anyway and reports its own success -- unless it is an aggregator that
    reads `needs` through the verdict script, which `gate` is and a second job
    legitimately may be. Without that exception the rule is wrong in the strict
    direction: it rejects the very shape the gate itself has.

    There is deliberately no special case for a MAY_SKIP job here. A waived
    job's skip IS absorbed by the verdict -- but check() already refuses a
    waived job that has any `needs:` at all, precisely so that no edge out of
    one exists to absorb anything, and a branch that the file's other rule makes
    unreachable is a branch nobody can watch fail.
    """
    job = jobs.get(name, {})
    cond = job.get("if") or ""
    if not any(tok in cond for tok in NON_PROPAGATING):
        return True
    return verdict_step(job) is not None


def reachable(jobs, direct):
    """Jobs whose failure can reach the gate, and the job each was reached by.

    The gate's DIRECT needs are read by the verdict itself, so each is
    covered. An edge from a covered job Y into X covers X only when a failed X
    really stops Y.
    """
    seen, stack, why = set(), list(direct), {}
    for d in direct:
        why[d] = None
    while stack:
        name = stack.pop()
        if name in seen or name not in jobs:
            continue
        seen.add(name)
        prop = propagates(jobs, name)
        for dep in jobs[name]["needs"]:
            # `why` is recorded whether or not the edge propagates, because a
            # job reached ONLY through a non-propagating consumer has to be
            # reported with that consumer named -- "not reachable at all" and
            # "reached through a job that runs anyway" are different defects
            # and the second is the one a reader will not otherwise see.
            why.setdefault(dep, name)
            if prop and dep not in seen:
                stack.append(dep)
    return seen, why


def env_of(lines, key):
    """The value of an env key in these lines, or None."""
    for line in lines:
        if COMMENT_RE.match(line):
            continue
        m = ENV_RE.match(line)
        if m and m.group(1) == key:
            return m.group(2).strip()
    return None


def env_count(lines, key):
    """How many places set this env key."""
    n = 0
    for line in lines:
        if COMMENT_RE.match(line):
            continue
        m = ENV_RE.match(line)
        if m and m.group(1) == key:
            n += 1
    return n


def resolve_env(gate, vstep, key):
    """(value the runner gives the verdict, number of places that set it).

    Step over job, which is how GitHub resolves it.
    """
    value = env_of(vstep, key) if vstep is not None else None
    if value is None:
        value = env_of(gate["job_lines"], key)
    return value, env_count(gate["lines"], key)


# Tokens that make a concurrency group unique per RUN, which satisfies "has a
# concurrency group" while deduplicating nothing -- the same shape as a hardcoded
# NEEDS map passing every other rule and gating nothing.
RUN_UNIQUE = ("github.run_id", "github.run_number", "github.run_attempt")

# Contexts a concurrency group may name that are the same for every run of one
# workflow, so a group built from them alone is a constant with extra steps.
CONSTANT_CONTEXTS = frozenset({"github.workflow", "github.repository", "github.repository_owner"})

# Contexts that are the same for every pull request when the workflow runs on
# pull_request_target: GitHub runs it on the base branch's last commit, so
# GITHUB_REF is the default branch and not the pull request.
PRT_SHARED_CONTEXTS = frozenset(
    {"github.ref", "github.ref_name", "github.ref_type", "github.base_ref", "github.event_name"}
)

# A dotted context reference inside an expression, after its string literals
# are blanked: `github.event.pull_request.number`, `github.ref`.
CONTEXT_REF_RE = re.compile(r"(?<![\w.])([A-Za-z_][\w-]*(?:\.[\w-]+)+)")

# The `private` runner label as a word: not `github.event.repository.private`,
# not a path such as `private/`.
PRIVATE_LABEL_RE = re.compile(r"(?<![\w.-])private(?![\w./-])")


def group_contexts(group):
    """The dotted context references a concurrency group's expressions name."""
    refs = set()
    for expr in re.findall(r"\$\{\{(.*?)\}\}", group):
        refs.update(CONTEXT_REF_RE.findall(re.sub(r"'(?:[^']|'')*'", "''", expr)))
    return frozenset(refs)


def workflow_triggers(text):
    """The events a workflow's `on:` names: `on: x`, `on: [x, y]`, or a block."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        m = re.match(r"""^["']?on["']?:[ \t]*(.*)$""", line)
        if not m:
            continue
        value = strip_comment(m.group(1)).strip()
        if value:
            return {e.strip().strip("\"'") for e in value.strip("[]").split(",") if e.strip()}
        events, child = set(), None
        for nxt in lines[i + 1:]:
            if not nxt.strip() or COMMENT_RE.match(nxt):
                continue
            if not nxt.startswith((" ", "\t")):
                break
            indent = len(nxt) - len(nxt.lstrip())
            child = indent if child is None else child
            if indent != child:
                continue
            item = nxt.strip()
            if item.startswith("- "):
                events.add(item[2:].strip().strip("\"'"))
            elif ":" in item:
                events.add(item.split(":", 1)[0].strip().strip("\"'"))
        return events
    return set()


# GitHub kills a job on a hosted runner at 360 minutes. A larger
# `timeout-minutes` therefore never takes effect: the platform ends the job with
# no timeout annotation, so a reader cannot tell a hang from an infrastructure
# fault. Not applied to a self-hosted runner, which has no such ceiling, nor to
# a `runs-on` this file cannot resolve.
HOSTED_TIMEOUT_CEILING = 360


def concurrency_block(text):
    """(present, group, cancel-in-progress) for the WORKFLOW-level key.

    `concurrency: <scalar>` is the documented short form and counts as a group.
    Returned values are comment-stripped; `None` means the key is absent, which
    is a different answer from the empty string.
    """
    lines = text.splitlines()
    for i, line in enumerate(lines):
        m = CONCURRENCY_RE.match(line)
        if not m:
            continue
        group = strip_comment(m.group(1)) or None
        cancel = queue = None
        for nxt in lines[i + 1:]:
            if not nxt.strip() or COMMENT_RE.match(nxt):
                continue
            if not nxt.startswith("  "):
                break  # a new top-level key; the block has ended
            sm = TOP_SUB_RE.match(nxt)
            if sm is None:
                break
            if sm.group(1) == "group":
                group = strip_comment(sm.group(2))
            elif sm.group(1) == "cancel-in-progress":
                cancel = strip_comment(sm.group(2))
            elif sm.group(1) == "queue":
                queue = strip_comment(sm.group(2))
        return True, group, cancel, queue
    return False, None, None, None


def job_concurrency(job):
    """(group, cancel-in-progress, queue) for a job's own `concurrency:`.

    `None` for the group means the job declares none.
    """
    lines = job["job_lines"]
    for i, line in enumerate(lines):
        m = JOB_CONCURRENCY_RE.match(line)
        if not m:
            continue
        group = strip_comment(m.group(1)) or None
        cancel = queue = None
        for nxt in lines[i + 1:]:
            if not nxt.strip() or COMMENT_RE.match(nxt):
                continue
            sm = JOB_SUB_RE.match(nxt)
            if sm is None:
                break
            key, value = sm.group(1), strip_comment(sm.group(2))
            if key == "group":
                group = value
            elif key == "cancel-in-progress":
                cancel = value
            elif key == "queue":
                queue = value
        return group, cancel, queue
    return None, None, None


def scalar(value):
    """A YAML scalar as the runner reads it: quotes removed, `${{ }}` unwrapped.

    `queue: "max"` and `queue: max` are the same value.
    """
    v = (value or "").strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
        v = v[1:-1]
    return unwrap(v)


def step_uses(step, action_re):
    """Whether a step's `uses:` (not a comment naming it) matches action_re."""
    return any(action_re.search(strip_comment(line)) for line in step if not COMMENT_RE.match(line))


def step_keys(step):
    """A step's keys and its `with:` inputs, by name, as scalars."""
    keys = {}
    for line in step:
        wm = STEP_WITH_RE.match(line)
        if wm and not COMMENT_RE.match(line):
            keys[wm.group(1)] = scalar(strip_comment(wm.group(2)))
    return keys


def permissions_at(lines, indent):
    """The `permissions:` declared at `indent` in lines: a {scope: level} map,
    the scalar (`read-all`, `write-all`) as a string, or None when there is no
    such key."""
    for i, line in enumerate(lines):
        m = PERMISSIONS_RE.match(line)
        if not m or len(m.group(1)) != indent:
            continue
        value = scalar(strip_comment(m.group(2)))
        if value:
            return value
        grants = {}
        for nxt in lines[i + 1:]:
            if not nxt.strip() or COMMENT_RE.match(nxt):
                continue
            if len(nxt) - len(nxt.lstrip()) <= indent:
                break
            km = re.match(r"^\s*([A-Za-z0-9_-]+):[ \t]*(.*)$", nxt)
            if km:
                grants[km.group(1)] = scalar(strip_comment(km.group(2)))
        return grants
    return None


def job_permissions(job, text):
    """What a job's token is granted: its own `permissions:`, or the
    workflow's when it declares none."""
    own = permissions_at(job["job_lines"], 4)
    return own if own is not None else permissions_at(text.splitlines(), 0)


def grants(perms, scope, level):
    """Whether perms (from job_permissions) give scope at least level."""
    if perms == "write-all":
        return True
    if perms == "read-all":
        return level == "read"
    if not isinstance(perms, dict):
        return False
    have = perms.get(scope, "none")
    return have == "write" or (level == "read" and have == "read")


def pull_request_paths(text):
    """The `paths:` filter of a workflow's `pull_request` trigger, or None
    when the trigger has none (or there is no such trigger)."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if not re.match(r"^  pull_request:[ \t]*(#.*)?$", line):
            continue
        for j in range(i + 1, len(lines)):
            nxt = lines[j]
            if not nxt.strip() or COMMENT_RE.match(nxt):
                continue
            if len(nxt) - len(nxt.lstrip()) <= 2:
                return None
            pm = re.match(r"^    paths:[ \t]*(.*)$", nxt)
            if not pm:
                continue
            rest = strip_comment(pm.group(1)).strip()
            if rest.startswith("["):
                return [a or b for a, b in QUOTED_RE.findall(rest)] or [
                    p.strip() for p in rest.strip("[]").split(",") if p.strip()
                ]
            out = []
            for item in lines[j + 1:]:
                im = re.match(r"^      - (.*)$", item)
                if not im:
                    break
                out.append(scalar(strip_comment(im.group(1))))
            return out
        return None
    return None


# Contexts that differ between the refs (or the runs) of one workflow, so a
# group segment naming one of them separates the refs.
PER_REF_CONTEXTS = frozenset(
    {"github.ref", "github.ref_name", "github.head_ref", "github.event.pull_request.number"} | set(RUN_UNIQUE)
)

# An expression that ends in `|| '<literal>'`: for the events that reach the
# fallback it is the literal, whatever its left side names.
LITERAL_FALLBACK_RE = re.compile(r"\|\|\s*'(?:[^']|'')*'\s*$")


def shared_by_every_ref(group):
    """Whether, for some event, the group holds the runs of every ref at once.

    It does unless one of its `${{ }}` segments names a per-ref context in
    every branch. A segment ending in `|| '<literal>'` does not: docs.yml's
    old `docs-${{ github.event_name == 'pull_request' && github.ref ||
    'gh-pages' }}` names github.ref, and was `docs-gh-pages` for main and
    every tag. Nor does `github.event_name`, which is `push` for both.
    """
    for expr in re.findall(r"\$\{\{(.*?)\}\}", group):
        if LITERAL_FALLBACK_RE.search(expr.strip()):
            continue
        if PER_REF_CONTEXTS & set(CONTEXT_REF_RE.findall(re.sub(r"'(?:[^']|'')*'", "''", expr))):
            return False
    return True


def queue_problems(where, group, cancel, queue):
    """The two `queue:` rules, for a workflow's or a job's concurrency block.

    A group shared by every ref has to queue its runs: with GitHub's default
    `queue: single` the group keeps one run pending and cancels it when the
    next arrives, which is how a docs push to main dropped a release tag's
    pending docs deploy. And `queue: max` beside a `cancel-in-progress` that
    can be true is a workflow validation error.
    """
    problems = []
    if shared_by_every_ref(group) and (scalar(cancel) != "false" or scalar(queue) != "max"):
        have = (
            f"`cancel-in-progress: {cancel}`" if cancel is not None else "no `cancel-in-progress`",
            f"`queue: {queue}`" if queue is not None else "no `queue`",
        )
        problems.append(
            f"{where} concurrency group {group!r} is shared by the runs of every ref "
            f"and declares {have[0]} and {have[1]}; declare `cancel-in-progress: false` and "
            f"`queue: max`, or GitHub cancels a waiting run when the next one arrives, which is how "
            f"a release tag's docs deploy was dropped by a docs push to main"
        )
    elif scalar(queue) == "max" and cancel is not None and scalar(cancel) != "false":
        problems.append(
            f"{where} concurrency group {group!r} declares `queue: max` beside "
            f"`cancel-in-progress: {cancel}`, which GitHub refuses as a workflow validation error "
            f"whenever the value is true"
        )
    return problems


def hygiene(text, path):
    """The rules that hold for EVERY workflow, not only for ci.yml's gate.

    A job with no `timeout-minutes` inherits six hours; a workflow with no
    `concurrency:` lets superseded runs keep going; a concurrency group shared
    by every ref that does not queue its runs drops a waiting one; a job on a
    runner its triggers do not allow queues for a day or puts a pull request's
    code on a persistent runner; and a setup-go cache has to match the pool the
    job runs on. Each is named per job and per file, because "some workflow is
    missing something" is not a report anybody acts on.
    """
    problems = []
    jobs, key_lines = parse(text)
    base = os.path.basename(path)
    for name, job in jobs.items():
        if job["runs_on"] is None:
            continue  # no runs-on at all; actionlint refuses that job
        runner = job["runs_on"].strip()
        # Rule: the self-hosted pool takes pushes to main of the workflows it
        # allowlists, which are MOVED_WORKFLOWS. In ci.yml a compute job uses
        # the routing expression, which sends only that event to the pool; in
        # every other workflow every job is on a GitHub-hosted runner. The
        # runner rule used to be asked of ci.yml alone, so bench.yml's
        # pull-request gate, cflite_pr.yml and labeler.yml (pull_request_target)
        # could each move to the pool with every gate green.
        if base in MOVED_WORKFLOWS:
            if runner not in (PR_LINUX_RUNNER, PR_CROSS_RUNNER) and not runner.startswith(HOSTED_PREFIXES):
                problems.append(
                    f"{path}: job `{name}` routes `runs-on: {runner}` with something other than the PR-safe runner "
                    "routing expression, which sends only a push to main to the self-hosted pool and every other "
                    "event, pull requests and dispatches included, to GitHub-hosted runners"
                )
        elif not runner.startswith(HOSTED_PREFIXES):
            problems.append(
                f"{path}: job `{name}` runs on `{runner or '(a list this check cannot read)'}`, which is not a "
                f"GitHub-hosted runner; the self-hosted pool takes pushes to main of {', '.join(MOVED_WORKFLOWS)} "
                f"only, so a job of {base} there queues until GitHub cancels it, and one a pull request starts "
                "puts the pull request's code on a persistent runner"
            )
        if runner == PR_CROSS_RUNNER:
            systems = re.findall(r"^\s+- os:\s*(\S+)\s*$", "\n".join(job["lines"]), re.M)
            if not systems or any(not system.startswith(HOSTED_PREFIXES) for system in systems):
                problems.append(f"{path}: job `{name}` must use hosted OS labels for pull requests")
        # Rule: never the `private` label. The org's private runner group
        # does not serve a public repository, so a job that names it queues
        # for a day; and it is the pool this repository's code must stay off.
        # Read from the job's own keys (runs-on, a matrix of runners), not its
        # steps' scripts.
        for line in job["job_lines"]:
            if COMMENT_RE.match(line):
                continue
            if PRIVATE_LABEL_RE.search(strip_comment(line)):
                problems.append(
                    f"{path}: job `{name}` names the `private` runner label ({line.strip()}); this public "
                    "repository never uses it"
                )
                break
    if not jobs:
        problems.append(
            f"{path}: parsed no jobs at all; this check could not read the workflow, "
            f"and a job it cannot read is a job it cannot ask about"
        )
        return problems
    if key_lines != len(jobs):
        problems.append(
            f"{path}: parsed {len(jobs)} job(s) from {key_lines} job key line(s); this check "
            f"could not read the workflow, and a job it cannot read is a job it cannot ask about"
        )

    present, group, cancel, queue = concurrency_block(text)
    if not present:
        problems.append(
            f"{path} has no `concurrency:`, so a superseded run of it keeps going: a new push "
            f"to a pull request leaves the old run burning a runner, and nothing serialises two "
            f"runs that write the same artefact"
        )
    else:
        if not group:
            problems.append(
                f"{path}'s `concurrency:` declares no group, so there is nothing for GitHub to "
                f"group runs by"
            )
        elif "${{" not in group:
            problems.append(
                f"{path}'s concurrency group is the constant {group!r}, so every run of the "
                f"workflow shares one group whatever its branch: a pull request would queue "
                f"behind, or cancel, main's run"
            )
        elif any(tok in group for tok in RUN_UNIQUE):
            problems.append(
                f"{path}'s concurrency group {group!r} is unique per run, so the declaration is "
                f"a no-op: it satisfies this rule and deduplicates nothing"
            )
        elif group_contexts(group) <= CONSTANT_CONTEXTS:
            problems.append(
                f"{path}'s concurrency group {group!r} names only {sorted(group_contexts(group))}, which is "
                f"the same for every run of the workflow, so every run shares one group whatever its branch: "
                f"a pull request would queue behind, or cancel, main's run"
            )
        elif "pull_request_target" in workflow_triggers(text) and group_contexts(group) <= (
            CONSTANT_CONTEXTS | PRT_SHARED_CONTEXTS
        ):
            problems.append(
                f"{path}'s concurrency group {group!r} is the same for every pull request: the workflow "
                f"runs on pull_request_target, where github.ref and github.base_ref are the base branch, "
                f"so a run for one pull request cancels or replaces another's; key it on "
                f"github.event.pull_request.number"
            )
        else:
            # Rule: a group shared by the runs of every ref for some event
            # queues them all, and `queue: max` is never beside a cancel that
            # can be true (queue_problems). A constant group is refused above
            # already, so this asks only about an expression.
            problems.extend(queue_problems(f"{path}'s", group, cancel, queue))
        if cancel is None:
            problems.append(
                f"{path}'s `concurrency:` does not declare `cancel-in-progress`, so the direction "
                f"is GitHub's default of false rather than a decision: an omitted direction is "
                f"indistinguishable from one nobody chose, and the two are opposite for a "
                f"pull-request workflow and a workflow that records a measurement"
            )

    # The same two rules for a JOB's own group, which is where docs.yml now
    # serialises its gh-pages deploys: `queue: max` keeps up to 100 waiting in
    # order, where the default kept one and a docs push to main cancelled a
    # waiting release tag's deploy, so that version was never published.
    for name in sorted(jobs):
        group, cancel, queue = job_concurrency(jobs[name])
        if group is not None:
            problems.extend(queue_problems(f"{path}: job `{name}`'s", group, cancel, queue))

    for name in sorted(jobs):
        raw = jobs[name]["timeout"]
        if raw is None:
            problems.append(
                f"{path}: job `{name}` has no `timeout-minutes`, so it inherits GitHub's default "
                f"of six hours: a job that stops making progress holds a runner for a working day "
                f"and the run reports nothing a reader can act on"
            )
            continue
        value = strip_comment(raw)
        if not value:
            problems.append(
                f"{path}: job `{name}` has `timeout-minutes:` with no value, which bounds nothing"
            )
            continue
        if "${{" in value:
            continue  # an expression; nothing static can judge what it resolves to
        try:
            minutes = int(value)
        except ValueError:
            problems.append(
                f"{path}: job `{name}`'s `timeout-minutes` is {value!r}, which is not a number "
                f"of minutes"
            )
            continue
        if minutes <= 0:
            problems.append(
                f"{path}: job `{name}`'s `timeout-minutes` is {minutes}, which is not a positive "
                f"number of minutes"
            )
            continue
        runs_on = jobs[name]["runs_on"] or ""
        if (
            minutes > HOSTED_TIMEOUT_CEILING
            and "self-hosted" not in runs_on
            and "${{" not in runs_on
        ):
            problems.append(
                f"{path}: job `{name}`'s `timeout-minutes` is {minutes}, above the "
                f"{HOSTED_TIMEOUT_CEILING}-minute ceiling GitHub enforces on a hosted runner, so "
                f"it never takes effect: the platform ends the job with no timeout annotation and "
                f"a reader cannot tell a hang from an infrastructure fault"
            )
    # Rule: inside a workflow that has moved to the self-hosted pool, a job on
    # a GitHub-hosted runner has to say why. The cost of getting this wrong is
    # asymmetric and that is the reason it is a rule: a job whose `runs-on`
    # names a pool that does not exist QUEUES rather than fails -- for the 24
    # hours GitHub allows -- while a job quietly left on `ubuntu-latest` just
    # costs money and nothing reports it. `.github/actionlint.yaml` catches the
    # first by declaring the custom labels; this catches the second.
    if os.path.basename(path) in MOVED_WORKFLOWS:
        for name in jobs:
            runs_on = (jobs[name]["runs_on"] or "").strip()
            if not runs_on:
                continue  # the `timeout-minutes` rules above already report a job this cannot read
            if "${{" in runs_on:
                continue  # an expression; nothing static can judge what it resolves to
            if not runs_on.startswith(HOSTED_PREFIXES):
                continue  # self-hosted, or a label list; this rule has nothing to ask
            key = f"{os.path.basename(path)}:{name}"
            if key not in HOSTED_REASONS:
                problems.append(
                    f"{path}: job `{name}` runs on the GitHub-hosted `{runs_on}` in a workflow "
                    f"whose compute is on {SELF_HOSTED_LINUX}, and HOSTED_REASONS does not say "
                    f"why: either move it, or name it there with the reason. An unexplained "
                    f"hosted job is how a bill that was cut grows back one job at a time"
                )
    # Rule: `actions/setup-go`'s cache has to match the pool the job runs on.
    # Both halves cost minutes and NEITHER IS EVER WRONG, so no test, no gate
    # and no bill reports them -- which is why this is a rule and not a review
    # note. A GitHub-hosted runner is ephemeral and sits beside the cache
    # service, so there the restore is necessary and takes ~20 s. A runner in
    # this pool is not ephemeral and is across the public internet from it: the
    # first self-hosted run of ci.yml spent 92 of 184 job-minutes in `setup-go`
    # restoring an 8.2 GB archive INTO A MACHINE THAT ALREADY HELD THE FILES,
    # and killed `generated` on its own ten-minute timeout while tarring 5.4 GB
    # back up (assumption C45.1).
    if os.path.basename(path) in MOVED_WORKFLOWS:
        for name in jobs:
            runs_on = (jobs[name]["runs_on"] or "").strip()
            if not runs_on:
                continue
            for step in jobs[name]["steps"]:
                if not any(SETUP_GO_RE.search(line) for line in step):
                    continue
                cache = None
                for line in step:
                    cm = SETUP_GO_CACHE_RE.match(line)
                    if cm:
                        cache = strip_comment(cm.group(1)).strip()
                where = f"{path}: job `{name}`'s `setup-go`"
                if "${{" in runs_on:
                    # compile-cross is one matrix straddling both pools, so a
                    # single static value would be wrong for one of its legs.
                    if cache is None or "${{" not in cache:
                        problems.append(
                            f"{where} sets `cache: {cache}` while the job's `runs-on` is the "
                            f"expression `{runs_on}`: one matrix spanning both pools needs the "
                            f"cache decided per leg, because the right answer differs by leg"
                        )
                elif "self-hosted" in runs_on:
                    if cache != "false":
                        problems.append(
                            f"{where} does not say `cache: false` on {SELF_HOSTED_LINUX}. The "
                            f"pool is not ephemeral, so $GOMODCACHE and $GOCACHE already persist "
                            f"on the runner's own disk; restoring them over the internet is pure "
                            f"cost and it is what made the first self-hosted run SLOWER than the "
                            f"hosted one it replaced"
                        )
                elif runs_on.startswith(HOSTED_PREFIXES):
                    if cache == "false":
                        problems.append(
                            f"{where} says `cache: false` on the GitHub-hosted `{runs_on}`, where "
                            f"the runner is ephemeral and keeps nothing between runs: every job "
                            f"would rebuild the module cache from zero"
                        )
    # Rule: a benchmark dashboard pushed to gh-pages lives outside every
    # directory docs.yml's mike deploys there. mike replaces a version's
    # directory whole on each deploy of it, and github-action-benchmark's
    # default directory, dev/bench, is inside mike's `dev` version: every docs
    # deploy from main deleted the dashboard and every night of its history,
    # and nothing reported it.
    for name in sorted(jobs):
        for step in jobs[name]["steps"]:
            if not any(BENCHMARK_ACTION_RE.search(line) for line in step if not COMMENT_RE.match(line)):
                continue
            keys = {}
            for line in step:
                wm = STEP_WITH_RE.match(line)
                if wm and not COMMENT_RE.match(line):
                    keys[wm.group(1)] = scalar(strip_comment(wm.group(2)))
            if keys.get("auto-push", "false") != "true":
                continue  # it commits and pushes nothing
            # And it keeps a bounded number of runs. The action keeps every run
            # unless `max-items-in-chart` says otherwise, and one of bench.yml's
            # adds about 5.4 MB to data.js, so the file would pass GitHub's
            # 100 MB limit, after which every push, and the job, fails.
            cap = keys.get("max-items-in-chart", "")
            if not cap.isdigit() or int(cap) == 0:
                problems.append(
                    f"{path}: job `{name}` pushes its benchmark dashboard with no positive "
                    f"`max-items-in-chart`, so data.js keeps every run until it passes GitHub's 100 MB file "
                    f"limit, and from then on the push, and the job, fails"
                )
            if keys.get("gh-pages-branch", "gh-pages") != "gh-pages":
                continue  # a branch of its own, which mike never writes
            data_dir = keys.get("benchmark-data-dir-path", BENCHMARK_DEFAULT_DIR).strip("./")
            if MIKE_DIR_RE.match(data_dir):
                problems.append(
                    f"{path}: job `{name}` pushes its benchmark dashboard to gh-pages under {data_dir}/, "
                    f"which is inside a directory docs.yml's mike deploys (dev/, latest/, or one per v* "
                    f"tag): the next docs deploy replaces that directory and deletes the dashboard and "
                    f"its history; set `benchmark-data-dir-path` outside them"
                )
    # Rule: INTEGRATION_PATHS, the paths an unlabelled pull request has to
    # touch for integration.yml to run any conformance suite, covers the files
    # that run the suites as well as the packages they build. Those are no Go
    # package's dependency, so `go list -deps` never names them, and a pull
    # request changing only one of them ran no suite.
    for line in text.splitlines():
        em = ENV_RE.match(line)
        if not em or em.group(1) != "INTEGRATION_PATHS" or COMMENT_RE.match(line):
            continue
        expr = scalar(strip_comment(em.group(2)))
        try:
            paths_re = re.compile(expr)
        except re.error as err:
            problems.append(f"{path}: INTEGRATION_PATHS {expr!r} is not a regular expression this check can read ({err})")
            continue
        for runner in INTEGRATION_RUNNER:
            if not paths_re.search(runner):
                problems.append(
                    f"{path}: INTEGRATION_PATHS does not match {runner}, which runs the conformance suites, "
                    f"so a pull request changing only it runs none of them"
                )
    for name in sorted(jobs):
        job = jobs[name]
        perms = job_permissions(job, text)
        steps = job["steps"]
        # Rule: ClusterFuzzLite's run_fuzzers is handed a token, and its job
        # may read artifacts. The action declares `github-token` required, but
        # a docker action's required input is not enforced: without it every
        # GitHub API call goes out as `Authorization: token ` and answers 401,
        # so no run downloads the corpus the batch run uploads, the previous
        # build or coverage, and each run fuzzes from nothing. Downloading an
        # artifact needs `actions: read`. A job CFLITE_TOKENLESS names must
        # have neither, for the reason it records.
        key = f"{base}:{name}"
        # Rule: run_fuzzers names the language build_fuzzers built. Each
        # action takes its own `language:`, defaulting to c++, and run_fuzzers
        # reads crashes and coverage by it; both workflows told build_fuzzers
        # go and left run_fuzzers on c++.
        built = {step_keys(s).get("language") or "c++" for s in steps if step_uses(s, CFLITE_BUILD_RE)}
        for step in steps:
            if not step_uses(step, CFLITE_RUN_RE):
                continue
            ran = step_keys(step).get("language") or "c++"
            if built and ran not in built:
                problems.append(
                    f"{path}: job `{name}`'s run_fuzzers step runs as `language: {ran}` and its build_fuzzers "
                    f"built {', '.join(sorted(built))}; run_fuzzers reads crashes and coverage by the language, "
                    f"and the action's default is c++"
                )
            if key in CFLITE_TOKENLESS:
                if step_keys(step).get("github-token"):
                    problems.append(
                        f"{path}: job `{name}`'s run_fuzzers step passes a `github-token`, which "
                        f"CFLITE_TOKENLESS forbids: {CFLITE_TOKENLESS[key]}"
                    )
                if grants(perms, "actions", "read"):
                    problems.append(
                        f"{path}: job `{name}` grants `actions: read` to a run_fuzzers job CFLITE_TOKENLESS "
                        f"keeps from downloading artifacts: {CFLITE_TOKENLESS[key]}"
                    )
                continue
            if not step_keys(step).get("github-token"):
                problems.append(
                    f"{path}: job `{name}`'s run_fuzzers step passes no `github-token`, an input the action "
                    f"requires and does not enforce: its API calls answer 401, so it downloads no corpus, "
                    f"build or coverage and every run fuzzes from nothing"
                )
            if not grants(perms, "actions", "read"):
                problems.append(
                    f"{path}: job `{name}` runs ClusterFuzzLite's run_fuzzers without `actions: read`, which "
                    f"its token needs to download the corpus artifact an earlier run uploaded"
                )
        # Rule: SARIF a job asks for is uploaded, and a job granted
        # `security-events: write` has a step that uses it. run_fuzzers only
        # writes cifuzz-sarif/results.sarif; uploading it is a step of its own.
        sarif_at = [i for i, s in enumerate(steps) if step_keys(s).get("output-sarif") == "true"]
        upload_at = [i for i, s in enumerate(steps) if step_uses(s, SARIF_UPLOAD_RE)]
        if sarif_at and not any(u > sarif_at[0] for u in upload_at):
            problems.append(
                f"{path}: job `{name}` asks for SARIF (`output-sarif: true`) and no later step uploads it with "
                f"github/codeql-action/upload-sarif, so the results never reach code scanning"
            )
        if grants(perms, "security-events", "write") and not upload_at:
            problems.append(
                f"{path}: job `{name}` grants `security-events: write` and no step uploads SARIF "
                f"(github/codeql-action/upload-sarif or analyze), so the token holds a write scope nothing uses"
            )
    for key in sorted(CFLITE_TOKENLESS):
        wf, _, job_name = key.partition(":")
        if wf != base:
            continue
        job = jobs.get(job_name)
        if job is None or not any(step_uses(s, CFLITE_RUN_RE) for s in job["steps"]):
            problems.append(
                f"{path}: CFLITE_TOKENLESS names job `{job_name}`, which runs no run_fuzzers step here, "
                f"so the entry holds nothing; remove it, or name the job that took its place"
            )
    # Rule: a pull-request `paths:` filter of a workflow that builds
    # ClusterFuzzLite's fuzzers reaches the files that decide the build
    # (CFLITE_INPUTS). A pull request changing only go.mod's `go` line started
    # no run, and a build it broke was first seen on main.
    if any(step_uses(s, CFLITE_BUILD_RE) for job in jobs.values() for s in job["steps"]):
        filt = pull_request_paths(text)
        if filt is not None:
            for f in CFLITE_INPUTS:
                if not any(glob_matches(g, f) for g in filt):
                    problems.append(
                        f"{path}: the pull_request `paths:` filter does not reach {f}, which decides what "
                        f"ClusterFuzzLite builds, so a pull request changing only it starts no fuzzing run"
                    )
    return problems


# The self-hosted pool this repository's compute runs on: the org's Default
# runner group, the `public` label, because the repository is public and the
# org's private runner group does not serve public repositories.
SELF_HOSTED_LINUX = "[self-hosted, Linux, X64, public]"

# Exact routing expressions. The pool takes pushes to main and nothing else, so
# the expressions route on that event and send every other one to GitHub's
# runners. They used to route on "not a pull request", which sent a
# workflow_dispatch to the pool (where a branch's dispatch queues for a day,
# because the pool admits ci.yml@refs/heads/main only) and would have sent any
# trigger added later, merge_group or pull_request_target included, there too.
PR_LINUX_RUNNER = '${{ fromJSON(github.event_name == \'push\' && github.ref == \'refs/heads/main\' && \'["self-hosted", "Linux", "X64", "public"]\' || \'["ubuntu-latest"]\') }}'
PR_CROSS_RUNNER = '${{ fromJSON(github.event_name == \'push\' && github.ref == \'refs/heads/main\' && toJSON(matrix.runner) || format(\'["{0}"]\', matrix.os)) }}'
# The expression the two above replaced, kept for the self-test row that
# proves it is refused.
OLD_LINUX_RUNNER = '${{ fromJSON(github.event_name == \'pull_request\' && \'["ubuntu-latest"]\' || \'["self-hosted", "Linux", "X64", "public"]\') }}'

# Workflows whose Linux jobs HAVE been moved to that pool. The rule below asks
# its question only of these, so it is a statement about what has been done
# rather than a wish: a workflow is added here by the change that moves it, and
# until then its hosted jobs are tracked in the maintenance notes, not excused one
# by one in a table that would be 25 rows of "not yet".
MOVED_WORKFLOWS = ("ci.yml",)

# `<workflow>:<job>` -> why that job is on a GITHUB-HOSTED runner inside a
# workflow that has otherwise moved. Named one by one and never as a class,
# because `runs-on: ubuntu-latest` is what anybody adding a job will type, and
# an unexplained hosted job is how a bill that was cut grows back one job at a
# time. The reason is printed in the report, so a reader can check the claim.
HOSTED_REASONS = {
    "ci.yml:modules": "coordination and not compute, 8s, and on the critical path: it hands out both matrices",
    "ci.yml:gate": "the verdict a branch rule keys on, 4s; a queued gate is a pull request that cannot merge, and the pool has been observed saturated",
    "ci.yml:workflows": "needs shellcheck, which the self-hosted image does not have and GitHub's does; moving it would make the Makefile's `CI will` warning false silently",
    "ci.yml:test-arm64": "ubuntu-24.04-arm: there is no self-hosted ARM runner, and this job is skipped on a private repository",
    "ci.yml:compile-cross": "every event but a push to main uses hosted runners; a push to main keeps self-hosted Windows and hosted macOS",
}

# A `runs-on` this rule reads as GitHub-hosted. Anything else -- a self-hosted
# label list, or an expression it cannot resolve -- is not asked for a reason.
HOSTED_PREFIXES = ("ubuntu-", "windows-", "macos-")


# Dependabot's `package-ecosystem` names mapped to the Renovate managers that
# read the same files. Renovate's `config:recommended` enables EVERY manager it
# detects, so an unrestricted Renovate covers every ecosystem Dependabot names
# whatever this table says; the table is only what makes a RESTRICTED Renovate --
# a genuine split by ecosystem, which is a legitimate shape -- answerable.
ECOSYSTEM_MANAGERS = {
    "gomod": ("gomod",),
    "github-actions": ("github-actions",),
    "pip": ("pip_requirements", "pip-compile", "pip_setup", "pipenv", "poetry"),
    "docker": ("dockerfile", "docker-compose"),
    "npm": ("npm",),
}

ECOSYSTEM_RE = re.compile(r"^[ \t]*-?[ \t]*package-ecosystem:[ \t]*[\"']?([A-Za-z0-9_-]+)")


def cflite_names(build_sh, path):
    """The names .clusterfuzzlite/build.sh gives its fuzzers are ones
    run_fuzzers takes for fuzzers, and no two sample targets share one.

    The build step's own check enumerates the out directory its own way, so a
    name run_fuzzers cannot find leaves build_fuzzers green and run_fuzzers
    reporting "No fuzz targets were found", which is how 39 nightly runs in a
    row fuzzed nothing.
    """
    naming = [line.strip() for line in build_sh.splitlines() if CFLITE_NAMING_RE.match(line)]
    if len(naming) != 1:
        return [f"{path} has {len(naming)} `fuzzer=` naming lines; this check reads exactly one"]
    problems, seen = [], {}
    for pkg, target in CFLITE_SAMPLE_TARGETS:
        try:
            done = subprocess.run(
                ["bash", "-c", naming[0] + '\nprintf "%s" "$fuzzer"'],
                env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "pkg": pkg, "target": target},
                capture_output=True, text=True, timeout=10, check=False,
            )
        except (OSError, subprocess.SubprocessError) as err:
            problems.append(f"{path}: its naming line could not be run for {pkg} {target} ({err})")
            continue
        name = done.stdout
        if done.returncode != 0 or not name:
            problems.append(f"{path}: its naming line named nothing for {pkg} {target} ({done.stderr.strip()})")
            continue
        stem, ext = os.path.splitext(os.path.basename(name))
        if not OSSFUZZ_TARGET_NAME_RE.match(stem) or ext not in OSSFUZZ_TARGET_EXTENSIONS:
            problems.append(
                f"{path} names {pkg} {target} {name!r}, which run_fuzzers does not take for a fuzzer: "
                f"oss-fuzz reads it as {stem!r} with the extension {ext!r}"
            )
        if name in seen:
            problems.append(f"{path} names both {seen[name]} and {pkg} {target} {name!r}")
        seen[name] = f"{pkg} {target}"
    return problems


def bots(dependabot_text, renovate_text, dependabot_path, renovate_path):
    """Two dependency bots over one dependency is a defect, not a configuration.

    Both files existing is fine when they cover DISJOINT ecosystems, and fine when
    one is disabled. Both enabled over the same ecosystem produces duplicate and
    conflicting pull requests, and the duplication is invisible until the second
    bot is installed -- which is the state this repository was in.
    """
    problems = []
    ecos = sorted(
        {
            m.group(1)
            for m in (ECOSYSTEM_RE.match(line) for line in dependabot_text.splitlines())
            if m
        }
    )
    if not ecos:
        problems.append(
            f"{dependabot_path} declares no `package-ecosystem`; this check could not read it, "
            f"and a bot config it cannot read is one it cannot ask about"
        )
        return problems
    try:
        cfg = json.loads(renovate_text)
    except ValueError as err:
        problems.append(
            f"{renovate_path} is not readable JSON ({err}); this check could not read it"
        )
        return problems
    if not isinstance(cfg, dict):
        problems.append(f"{renovate_path} is not a JSON object; this check could not read it")
        return problems
    if cfg.get("enabled") is False:
        return problems
    managers = cfg.get("enabledManagers")
    if managers is None:
        overlap, why = ecos, "it declares no `enabledManagers`, so it covers every manager it detects"
    else:
        overlap = [e for e in ecos if set(ECOSYSTEM_MANAGERS.get(e, (e,))) & set(managers)]
        why = f"its `enabledManagers` is {sorted(managers)}"
    if overlap:
        problems.append(
            f"{dependabot_path} and {renovate_path} are BOTH enabled over {overlap}: {why}. Two "
            f"bots updating one dependency produce duplicate and conflicting pull requests; "
            f"disable one, or scope them to disjoint ecosystems"
        )
    return problems


PERF_CRITICAL_LABEL = "perf-critical"
LABEL_KEY_RE = re.compile(r"^[\"']?([A-Za-z0-9_/.-]+)[\"']?:[ \t]*(#.*)?$")
QUOTED_RE = re.compile(r"\"([^\"]*)\"|'([^']*)'")


def label_globs(labeler_text, label):
    """The `any-glob-to-any-file` globs of one label in an actions/labeler
    configuration, in either list form, or None when the label is not there."""
    globs, in_label, in_list = None, False, False
    for line in labeler_text.splitlines():
        if not line.strip() or COMMENT_RE.match(line):
            continue
        if not line.startswith((" ", "\t", "-")):
            m = LABEL_KEY_RE.match(line)
            in_label = m is not None and m.group(1) == label
            in_list = False
            if in_label:
                globs = []
            continue
        if not in_label:
            continue
        body = strip_comment(line)
        if "any-glob-to-any-file:" in body:
            rest = body.split("any-glob-to-any-file:", 1)[1].strip()
            if rest.startswith("["):
                globs.extend(a or b for a, b in QUOTED_RE.findall(rest))
                in_list = False
            else:
                in_list = True
            continue
        item = re.match(r"^\s*-\s+(.*)$", body)
        if in_list and item and ":" not in item.group(1):
            globs.append(scalar(item.group(1)))
            continue
        in_list = False
    return globs


def glob_matches(glob, path):
    """minimatch, as actions/labeler applies it to a changed file: `**` spans
    directories, `*` and `?` stay inside one."""
    rx = ""
    i = 0
    while i < len(glob):
        if glob.startswith("**/", i):
            rx += "(?:.*/)?"
            i += 3
        elif glob.startswith("**", i):
            rx += ".*"
            i += 2
        elif glob[i] == "*":
            rx += "[^/]*"
            i += 1
        elif glob[i] == "?":
            rx += "[^/]"
            i += 1
        else:
            rx += re.escape(glob[i])
            i += 1
    return re.fullmatch(rx, path) is not None


def touched(labeler_text, paths):
    """The changed paths the `perf-critical` globs match, or None when the
    label is not there. bench.yml's gate runs on a pull request with any."""
    globs = label_globs(labeler_text, PERF_CRITICAL_LABEL)
    if not globs:
        return None
    return [p for p in paths if any(glob_matches(g, p) for g in globs)]


# How bench.yml's gate job reaches the decision: a step that pipes the change
# through `--touched` over labeler.yml.
TOUCHED_STEP_RE = re.compile(r"gate-parity\.py\s+--touched\s+\.github/labeler\.yml")
GIT_DIFF_NAMES_RE = re.compile(r"\bgit\b.*\bdiff\b.*--name-only")


def bench_gate(bench_text, bench_path):
    """bench.yml's `gate` job decides from the change, not from a label.

    It was `if: ... contains(github.event.pull_request.labels.*.name,
    'perf-critical')`. The `opened` event's payload holds no label yet, since
    labeler.yml runs beside it, and the `labeled` event for the label
    labeler.yml then adds never starts a run: actions/labeler uses the
    workflow's GITHUB_TOKEN, and GitHub starts no workflow for an event that
    token caused. So a pull request's first revision was never gated, and one
    merged as opened never was at all.
    """
    jobs, _ = parse(bench_text)
    job = jobs.get("gate")
    if job is None:
        return [f"{bench_path} has no `gate` job; this check could not read the pull-request gate"]
    problems = []
    if "labels" in (job["if"] or ""):
        problems.append(
            f"{bench_path}: the `gate` job's if: reads the pull request's labels ({job['if']}); "
            f"the `perf-critical` label labeler.yml adds starts no run (GITHUB_TOKEN events start "
            f"none), so the gate skips a pull request's first revision. Decide in a step instead"
        )
    # Any line of a step, since the call sits inside a `run: |` block; a
    # comment naming it is not a step that runs it.
    decides = any(
        TOUCHED_STEP_RE.search(strip_comment(line))
        for step in job["steps"]
        for line in step
        if not COMMENT_RE.match(line)
    )
    if not decides:
        problems.append(
            f"{bench_path}: the `gate` job does not decide from the change: no step runs "
            f"`hack/gate-parity.py --touched .github/labeler.yml` over the changed paths, so the "
            f"gate cannot know a pull request touches a perf-critical path"
        )
    # git diff detects renames by default and lists a moved file by its new
    # path only, so a file moved out of a perf-critical directory matched no
    # glob and the move was not gated.
    for step in job["steps"]:
        for line in step:
            body = strip_comment(line)
            if COMMENT_RE.match(line) or not GIT_DIFF_NAMES_RE.search(body):
                continue
            if "--no-renames" not in body:
                problems.append(
                    f"{bench_path}: the `gate` job lists the change with `git diff --name-only` and no "
                    f"--no-renames ({body.strip()}), so a file moved out of a perf-critical path is listed by "
                    f"its new path only and the move is not gated"
                )
    return problems


def labels(labeler_text, critical_text, labeler_path, critical_path, bench_text=None, bench_path=None, gated=None):
    """The `perf-critical` globs reach every path hack/perf-critical.txt names
    and every path in `gated`, and bench.yml's gate decides from them
    ([bench_gate]).

    `gated` is what `hack/gate-if-touched.sh --which pr` keeps of the tracked
    paths and of a new file in each of their directories: the code the `pr`
    gate measures (each gated package's own files, the root's among them),
    budgets.yaml and the gate's own code. The globs missed the root's
    handler.go, async.go and hooks.go, middleware, benchmarks/hooks and
    budgets.yaml, so `make gate-if-touched` gated a change to any of them and
    bench.yml did not.

    bench.yml's pull-request regression gate runs on a pull request whose
    change the `perf-critical` globs of labeler.yml match (or one a person
    labels `perf` or `perf-critical`), and docs/contributing/performance.md
    says a pull request touching a perf-critical path is gated. The two lists
    were written by hand and nothing compared them: the label reached 8 of the
    24 paths. A path that is a directory is reached when a file anywhere below
    it is; one that names a file, when that file is.
    """
    problems = []
    if bench_text is not None:
        problems += bench_gate(bench_text, bench_path)
    critical = [
        line.strip()
        for line in critical_text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    if not critical:
        problems.append(f"{critical_path} names no path; this check could not read it")
        return problems
    globs = label_globs(labeler_text, PERF_CRITICAL_LABEL)
    if not globs:
        problems.append(
            f"{labeler_path} declares no `{PERF_CRITICAL_LABEL}` label with an any-glob-to-any-file list, "
            f"so no pull request is labelled for bench.yml's regression gate"
        )
        return problems
    for p in critical:
        p = p.rstrip("/")
        samples = [p] if "." in p.rsplit("/", 1)[-1] else [f"{p}/x.go", f"{p}/sub/x.go"]
        missed = [s for s in samples if not any(glob_matches(g, s) for g in globs)]
        if missed:
            problems.append(
                f"{labeler_path}: the `{PERF_CRITICAL_LABEL}` label does not reach {p} (no glob matches "
                f"{missed[0]}), which {critical_path} names, so a pull request changing only it does not "
                f"run bench.yml's regression gate; add \"{p}/**\" to the label's globs"
                if len(samples) > 1
                else f"{labeler_path}: the `{PERF_CRITICAL_LABEL}` label does not reach {p}, which "
                f"{critical_path} names, so a pull request changing only it does not run bench.yml's "
                f"regression gate"
            )
    if gated is not None and not gated:
        problems.append(
            "`hack/gate-if-touched.sh --which pr` gated no tracked path; this check could not read the gate's rule"
        )
    # One line per directory, since the root alone has hundreds of files.
    missed = {}
    for p in gated or []:
        if not any(glob_matches(g, p) for g in globs):
            missed.setdefault(os.path.dirname(p) or ".", []).append(p)
    for d in sorted(missed):
        ps = missed[d]
        problems.append(
            f"{labeler_path}: the `{PERF_CRITICAL_LABEL}` globs do not reach {ps[0]}"
            f"{f' or {len(ps) - 1} other path(s) in {d}' if len(ps) > 1 else ''}, which `make gate-if-touched` "
            f"gates (the `pr` gate measures it), so a pull request changing only it is gated before landing "
            f"and not by bench.yml"
        )
    return problems


def check(text, path=".github/workflows/ci.yml"):
    problems = []
    jobs, key_lines = parse(text)
    # A parser that stops understanding the file has to say so; "no problems"
    # from a parse that found nothing is the failure this file is about.
    if len(jobs) < 5:
        problems.append(
            f"{path}: parsed {len(jobs)} job(s); this check could not read the workflow"
        )
        return problems
    # And the same rule one job at a time. The check above fires on a wholesale
    # parse failure; losing ONE job out of thirteen is the shape that matters,
    # because `check()` only asks about jobs `parse()` recorded.
    if key_lines != len(jobs):
        problems.append(
            f"{path}: parsed {len(jobs)} job(s) from {key_lines} job key line(s); this check "
            f"could not read the workflow, and a job it cannot read is a job it cannot ask about"
        )
    if GATE not in jobs:
        problems.append(f"{path} has no `{GATE}` job, so nothing aggregates its jobs")
        return problems

    gate = jobs[GATE]
    covered, why = reachable(jobs, gate["needs"])
    for name in jobs:
        if name in covered or name in WAIVERS:
            continue
        via = why.get(name)
        if via is not None and via in jobs:
            cond = jobs[via].get("if") or "(none)"
            problems.append(
                f"job `{name}` is reached only through `{via}`, which runs `if: {cond}` and "
                f"therefore runs even when `{name}` fails, so its failure cannot fail the gate"
            )
        else:
            problems.append(
                f"job `{name}` is not reachable from `{GATE}`'s needs, so its failure "
                f"cannot fail the gate a branch rule keys on"
            )
    for name in WAIVERS:
        if name not in jobs:
            problems.append(f"`{name}` is waived out of `{GATE}` but is not a job of {path}")
        elif name in covered and name != GATE:
            problems.append(f"`{name}` is waived out of `{GATE}` but IS reachable from it")

    # Rule 6. A job the gate covers may not carry JOB-level `continue-on-error`.
    # Read the module docstring for why this holds without settling what
    # `needs.<job>.result` reports for such a job: both answers are wrong, one by
    # gating nothing and one by saying the opposite of what it does.
    for name in sorted(set(covered) | {GATE}):
        if name not in jobs:
            continue
        coe = strip_comment(jobs[name]["continue_on_error"] or "")
        if coe and coe.lower() != "false":
            problems.append(
                f"job `{name}` is covered by `{GATE}` and carries job-level "
                f"`continue-on-error: {coe}`: either GitHub reports its `needs` result as success, "
                f"in which case the gate is green over a red job, or it reports failure, in which "
                f"case the flag does nothing and tells a reader the opposite -- neither is a shape "
                f"the required check may have. A step-level continue-on-error with a re-raising "
                f"step is the legitimate form and is not this"
            )

    if unwrap(gate.get("if")) != GATE_IF:
        problems.append(
            f"`{GATE}`'s `if:` is {gate.get('if')!r}, want `{GATE_IF}`: GitHub skips `{GATE}` "
            f"as soon as a job it needs fails, and a required check that was SKIPPED does not "
            f"block a merge -- so without this line the gate reports nothing and the pull "
            f"request merges over a red job"
        )

    vstep = verdict_step(gate)
    if vstep is None:
        problems.append(
            f"no step of `{GATE}` has `run:` hack/ci-gate-verify.sh, so its verdict is not the "
            f"one with a self-test"
        )

    needs_env, needs_n = resolve_env(gate, vstep, "NEEDS")
    if needs_env != NEEDS_EXPR:
        problems.append(
            f"`{GATE}`'s NEEDS is {needs_env!r}, want {NEEDS_EXPR!r}: a literal map passes "
            f"every other rule here and gates nothing"
        )
    if needs_n > 1:
        problems.append(
            f"`{GATE}` sets NEEDS in {needs_n} places: GitHub resolves a step's `env:` over the "
            f"job's, so a decoy is set more than once and the value this check reads need not be "
            f"the value the verdict receives"
        )

    raw, may_skip_n = resolve_env(gate, vstep, "MAY_SKIP")
    if may_skip_n > 1:
        problems.append(
            f"`{GATE}` sets MAY_SKIP in {may_skip_n} places: GitHub resolves a step's `env:` over "
            f"the job's, so a decoy is set more than once and the value this check reads need not "
            f"be the value the verdict receives"
        )
    listed = [p for p in re.split(r"[,\s]+", raw or "") if p]
    if set(listed) != set(MAY_SKIP_CONDITIONS):
        problems.append(
            f"`{GATE}`'s MAY_SKIP is {sorted(listed)}, want {sorted(MAY_SKIP_CONDITIONS)}: a "
            f"skip is accepted for every job it names, so widening it makes the required gate "
            f"a rubber stamp"
        )
    for name in listed:
        if name not in jobs:
            problems.append(f"MAY_SKIP names `{name}`, which is not a job of {path}")
            continue
        want = MAY_SKIP_CONDITIONS.get(name)
        got = jobs[name].get("if")
        if not got:
            problems.append(
                f"MAY_SKIP waives `{name}`, which carries no job-level `if:`; a job with no "
                f"skip condition has no declared reason to be skipped"
            )
        elif want is not None and got != want:
            problems.append(
                f"MAY_SKIP waives `{name}` on `if: {want}`, but the job now reads `if: {got}`; "
                f"the waiver IS the condition, so a changed condition has to be re-justified"
            )
        if jobs[name]["needs"]:
            problems.append(
                f"MAY_SKIP waives `{name}`, which has `needs: {jobs[name]['needs']}`; a job "
                f"skipped by a failed prerequisite is marked skipped too and would be accepted "
                f"as the declared skip"
            )
    return problems


def _probe_consumer(cond):
    """A `probeonly` job whose ONLY consumer is `workflows`, carrying `cond`.

    Anchored on the job key line alone, so an edit to the `workflows` job's
    name or description cannot quietly turn the mutation into a no-op.
    """

    def mutate(text):
        return text.replace(
            "  workflows:\n",
            "  probeonly:\n    name: probe\n    runs-on: " + PR_LINUX_RUNNER + "\n"
            "    timeout-minutes: 10\n"
            "    steps:\n      - run: 'true'\n\n"
            f"  workflows:\n    needs: probeonly\n    if: {cond}\n",
            1,
        )

    return mutate


# A second aggregator: `if: always()`, so it RUNS when its prerequisite failed,
# but it reads the results through the verdict script and goes red for them --
# which is exactly what `gate` is. Rule 1 has to accept it, or it is wrong in
# the strict direction about the file's own central shape.
_SUBGATE = (
    "  probeonly:\n    name: probe\n    runs-on: " + PR_LINUX_RUNNER + "\n"
    "    timeout-minutes: 10\n"
    "    steps:\n      - run: 'true'\n\n"
    "  subgate:\n    name: subgate\n    if: always()\n    needs: [probeonly]\n"
    "    runs-on: " + PR_LINUX_RUNNER + "\n    timeout-minutes: 10\n    steps:\n"
    "      - name: verify\n        env:\n          NEEDS: ${{ toJSON(needs) }}\n"
    "        run: ./hack/ci-gate-verify.sh\n\n"
    "  workflows:\n"
)


# One row per rule: a mutation of the real workflow that MUST produce a
# problem, named by words the problem has to contain. A rule whose mutation
# still passes is a rule that cannot fail. Every one of these was first
# demonstrated by a reviewer against the unmutated check.
MUTATIONS = [
    (
        "a compute job sends pull requests directly to self-hosted runners",
        lambda t: t.replace(PR_LINUX_RUNNER, SELF_HOSTED_LINUX, 1),
        "PR-safe runner routing",
    ),
    (
        "cross compilation bypasses the pull-request runner selection",
        lambda t: t.replace(PR_CROSS_RUNNER, "${{ matrix.runner }}", 1),
        "PR-safe runner routing",
    ),
    (
        # The expression ci.yml used to carry: it routes on "not a pull
        # request", so a workflow_dispatch went to the pool, and so would any
        # trigger added later (merge_group, pull_request_target).
        "a compute job routed on `not a pull request` again",
        lambda t: t.replace(PR_LINUX_RUNNER, OLD_LINUX_RUNNER, 1),
        "PR-safe runner routing",
    ),
    (
        "compile-cross's Windows leg given the private label",
        lambda t: t.replace("runner: [self-hosted, Windows, X64, public]", "runner: [self-hosted, Windows, X64, private]", 1),
        "`private` runner label",
    ),
    (
        "a cross compilation PR leg names a persistent runner",
        lambda t: t.replace("- os: windows-latest", "- os: self-hosted", 1),
        "hosted OS labels",
    ),
    (
        # The regression this rule exists for, and the cheapest one to make:
        # `runs-on: ubuntu-latest` is what anybody adding or editing a job
        # types, and a job quietly back on a hosted runner costs money while
        # nothing reports it. The sibling failure -- a label naming a pool no
        # runner carries -- is NOT here because it does not fail at all, it
        # QUEUES for the 24 hours GitHub allows; `.github/actionlint.yaml`
        # declares the custom labels so that `make workflows-lint` catches it
        # instead, watched failing on a `privat` typo.
        "a moved job reverted to a GitHub-hosted runner",
        lambda t: t.replace(
            "    runs-on: " + PR_LINUX_RUNNER,
            "    runs-on: ubuntu-latest",
            1,
        ),
        "grows back",
    ),
    (
        # The regression that cost 92 job-minutes and killed `generated`: the
        # cache input is the default, so DELETING the line is the mutation, and
        # it is exactly what someone copying another job's `setup-go` block
        # would produce.
        "a self-hosted job restored the module cache again",
        lambda t: t.replace(
            "          go-version-file: go.mod\n          cache: ${{ github.event_name != 'push' || github.ref != 'refs/heads/main' }}\n", "          go-version-file: go.mod\n", 1
        ),
        "decided per leg",
    ),
    (
        # And the other half, which is just as silent: `cache: false` carried
        # onto a hosted runner, where nothing survives the job.
        "cache: false carried onto a GitHub-hosted runner",
        lambda t: t.replace(
            "          cache-dependency-path: hack/tools/go.sum",
            "          cache: false",
            1,
        ),
        "ephemeral",
    ),
    (
        # The third branch of the same rule, and the one a reader is most
        # likely to "simplify": compile-cross is a single matrix whose legs sit
        # in DIFFERENT pools, so any static value is wrong for one of them.
        # Note what the mutation does NOT trip -- the runs-on rule skips an
        # expression it cannot resolve, so without this branch nothing asks.
        "a cache decided per leg collapsed to one static value",
        lambda t: t.replace(
            "          cache: ${{ github.event_name != 'push' || github.ref != 'refs/heads/main' || matrix.os == 'macos-latest' }}",
            "          cache: false",
            1,
        ),
        "decided per leg",
    ),
    (
        "MAY_SKIP widened to every job",
        lambda t: t.replace(
            "MAY_SKIP: test-arm64",
            "MAY_SKIP: fmt, lint, stdlib-only, test, test-arm64, compile-cross, "
            "build-modules, harness, checks, generated, workflows",
        ),
        "rubber stamp",
    ),
    (
        "the waived job's if: replaced with false",
        lambda t: t.replace(
            "    if: ${{ !github.event.repository.private }}", "    if: false"
        ),
        "re-justified",
    ),
    (
        "the waived job gains a needs:",
        lambda t: t.replace(
            "  test-arm64:\n    name: test arm64 (core)",
            "  test-arm64:\n    needs: modules\n    name: test arm64 (core)",
        ),
        "failed prerequisite",
    ),
    (
        "a job dropped from the gate's needs",
        lambda t: t.replace(", generated, workflows]", ", workflows]"),
        "not reachable",
    ),
    (
        "NEEDS hardcoded instead of toJSON(needs)",
        lambda t: t.replace(
            "NEEDS: ${{ toJSON(needs) }}", "NEEDS: '{\"fmt\":{\"result\":\"success\"}}'"
        ),
        "gates nothing",
    ),
    (
        "the verdict replaced with an inline expression",
        lambda t: t.replace(
            "run: ./hack/ci-gate-verify.sh", "run: jq -e . <<< \"$NEEDS\""
        ),
        "self-test",
    ),
    (
        "the verdict replaced but still named in a comment",
        lambda t: t.replace(
            "run: ./hack/ci-gate-verify.sh",
            'run: jq -e . <<< "$NEEDS"  # was: ./hack/ci-gate-verify.sh',
        ),
        "self-test",
    ),
    (
        "a decoy job-level MAY_SKIP over a widened step-level one",
        lambda t: t.replace(
            "  gate:\n    name: gate\n    if: always()\n",
            "  gate:\n    name: gate\n    if: always()\n    env:\n      MAY_SKIP: test-arm64\n",
        ).replace(
            "MAY_SKIP: test-arm64\n        run:",
            "MAY_SKIP: fmt, lint, stdlib-only, test, test-arm64, compile-cross, "
            "build-modules, harness, checks, generated, workflows\n        run:",
        ),
        "rubber stamp",
    ),
    (
        "a decoy job-level NEEDS over a hardcoded step-level one",
        lambda t: t.replace(
            "  gate:\n    name: gate\n    if: always()\n",
            "  gate:\n    name: gate\n    if: always()\n    env:\n"
            "      NEEDS: ${{ toJSON(needs) }}\n",
        ).replace(
            "          NEEDS: ${{ toJSON(needs) }}\n",
            "          NEEDS: '{\"fmt\":{\"result\":\"success\"}}'\n",
        ),
        "gates nothing",
    ),
    (
        "MAY_SKIP set at job level as well as on the verdict step",
        lambda t: t.replace(
            "  gate:\n    name: gate\n    if: always()\n",
            "  gate:\n    name: gate\n    if: always()\n    env:\n      MAY_SKIP: test-arm64\n",
        ),
        "sets MAY_SKIP in 2 places",
    ),
    (
        "NEEDS set at job level as well as on the verdict step",
        lambda t: t.replace(
            "  gate:\n    name: gate\n    if: always()\n",
            "  gate:\n    name: gate\n    if: always()\n    env:\n"
            "      NEEDS: ${{ toJSON(needs) }}\n",
        ),
        "sets NEEDS in 2 places",
    ),
    (
        "the gate's own if: always() removed",
        lambda t: t.replace(
            "  gate:\n    name: gate\n    if: always()\n", "  gate:\n    name: gate\n"
        ),
        "does not block a merge",
    ),
    (
        "the gate's if: weakened to success()",
        lambda t: t.replace("  gate:\n    name: gate\n    if: always()\n",
                            "  gate:\n    name: gate\n    if: success()\n"),
        "does not block a merge",
    ),
    (
        "a job reached only through an always() consumer",
        _probe_consumer("always()"),
        "runs even when",
    ),
    (
        "a job reached only through a failure() consumer",
        _probe_consumer("${{ failure() }}"),
        "runs even when",
    ),
    (
        "a job reached only through a success() || failure() consumer",
        _probe_consumer("${{ success() || failure() }}"),
        "runs even when",
    ),
    (
        "a job whose key line carries a trailing comment",
        lambda t: t.replace(
            "  workflows:\n",
            "  probejob: # split out of checks\n    name: probe\n    runs-on: " + PR_LINUX_RUNNER + "\n"
            "    timeout-minutes: 10\n    steps:\n      - run: 'true'\n\n  workflows:\n",
            1,
        ),
        "not reachable",
    ),
    (
        "a job key this parser cannot read at all",
        lambda t: t.replace(
            "  workflows:\n",
            "  \"probejob\":\n    name: probe\n    runs-on: " + PR_LINUX_RUNNER + "\n"
            "    timeout-minutes: 10\n    steps:\n      - run: 'true'\n\n  workflows:\n",
            1,
        ),
        "could not read the workflow",
    ),
    (
        "the jobs: block renamed so the parser finds nothing",
        lambda t: t.replace("\njobs:\n", "\njobz:\n"),
        "could not read the workflow",
    ),
    # The timeout rule, four ways. The first is the defect as it stood in this
    # file -- thirteen jobs, no bound -- reduced to one job.
    (
        "a job's timeout-minutes deleted",
        lambda t: t.replace("    timeout-minutes: 60\n", "", 1),
        "no `timeout-minutes`",
    ),
    (
        "a timeout-minutes key with no value",
        lambda t: t.replace(
            "    timeout-minutes: 60\n", "    timeout-minutes:\n", 1
        ),
        "bounds nothing",
    ),
    (
        "a timeout of zero minutes",
        lambda t: t.replace(
            "    timeout-minutes: 60\n", "    timeout-minutes: 0\n", 1
        ),
        "not a positive number",
    ),
    (
        # Anchored on `gate`, which is still GitHub-hosted, and NOT on the
        # `test` job's 130 as it was: `test` moved to the self-hosted pool,
        # where this rule correctly does NOT apply, so the old anchor left
        # this mutation passing over a rule it no longer reached. A guard
        # whose own test stops testing it as the tree moves is the shape
        # the maintenance notes calls bounds decay, and this is an instance of
        # it caught by the self-test rather than in review.
        "a timeout above the ceiling a hosted runner enforces",
        lambda t: t.replace(
            "    timeout-minutes: 10\n",
            "    timeout-minutes: 1300\n",
            1,
        ),
        "never takes effect",
    ),
    # The concurrency rule, four ways: absent, a constant group, a group that is
    # unique per run, and an unstated direction.
    (
        "the workflow-level concurrency: key renamed away",
        lambda t: t.replace("\nconcurrency:\n", "\nconcurrencz:\n", 1),
        "has no `concurrency:`",
    ),
    (
        "a concurrency group that is a constant",
        lambda t: t.replace(
            "  group: ci-${{ github.workflow }}-${{ github.ref }}\n", "  group: ci\n", 1
        ),
        "shares one group",
    ),
    (
        "a concurrency group keyed on the run id, so it groups nothing",
        lambda t: t.replace(
            "  group: ci-${{ github.workflow }}-${{ github.ref }}\n",
            "  group: ci-${{ github.run_id }}\n",
            1,
        ),
        "no-op",
    ),
    (
        "cancel-in-progress left unstated",
        lambda t: t.replace(
            "  cancel-in-progress: ${{ github.event_name == 'pull_request' }}\n", "", 1
        ),
        "does not declare `cancel-in-progress`",
    ),
    # And rule 6: a gated job that cannot fail the gate because it is allowed to
    # fail by itself.
    (
        "a gated job given job-level continue-on-error",
        lambda t: t.replace(
            "  checks:\n    name: ratchet, ADRs, models, generated files, workspace\n",
            "  checks:\n    continue-on-error: true\n"
            "    name: ratchet, ADRs, models, generated files, workspace\n",
            1,
        ),
        "continue-on-error",
    ),
]

# The other direction. A rule that is wrong in the strict direction rejects a
# workflow that gates correctly, and the cost of that is a check somebody turns
# off. These shapes MUST stay clean; the unmutated file is the first of them.
CLEAN = [
    (
        "a second aggregator that re-reads the needs it was handed",
        lambda t: t.replace("  workflows:\n", _SUBGATE, 1).replace(
            ", generated, workflows]", ", generated, workflows, subgate]"
        ),
    ),
    (
        "a consumer whose if: names no status function",
        _probe_consumer("${{ github.event_name == 'push' }}"),
    ),
    (
        "a consumer whose if: is plain success()",
        _probe_consumer("${{ success() }}"),
    ),
    # The three shapes the new rules must NOT reject. Each is a legitimate thing
    # somebody will write, and rejecting it is how a check gets turned off.
    (
        "cancel-in-progress: false, which is right for a workflow that records",
        lambda t: t.replace(
            "  cancel-in-progress: ${{ github.event_name == 'pull_request' }}\n",
            "  cancel-in-progress: false\n",
            1,
        ),
    ),
    (
        "a timeout-minutes given as an expression",
        lambda t: t.replace(
            "    timeout-minutes: 20\n",
            "    timeout-minutes: ${{ fromJSON(vars.BUILD_TIMEOUT) }}\n",
            1,
        ),
    ),
    (
        "a STEP-level continue-on-error, which rule 6 does not reach",
        lambda t: t.replace(
            "      - run: make workflows-lint\n",
            "      - run: make workflows-lint\n        continue-on-error: true\n",
            1,
        ),
    ),
]


# The every-workflow rules watched failing on the OTHER workflows, which the
# two tables above cannot reach: they mutate ci.yml only, and it was outside
# ci.yml that the runner rule asked nothing at all. Each row names a file beside
# ci.yml, a mutation of it, and words the problem has to contain.
_FIRST_HOSTED = "    runs-on: ubuntu-latest\n"
_POOL = "    runs-on: [self-hosted, Linux, X64, public]\n"
_LABELER_GROUP = "  group: labeler-${{ github.workflow }}-${{ github.event.pull_request.number }}\n"
_DOCS_QUEUE = "      queue: max\n"
_DOCS_CANCEL = "      cancel-in-progress: false\n"
_DOCS_WORKFLOW_GROUP = "  group: docs-${{ github.ref }}\n"
_DOCS_WORKFLOW_CANCEL = "  cancel-in-progress: ${{ github.event_name == 'pull_request' }}\n"
_DOCS_OLD_GROUP = "  group: docs-${{ github.event_name == 'pull_request' && github.ref || 'gh-pages' }}\n"
_BENCH_DIR = "          benchmark-data-dir-path: bench\n"
_BENCH_CAP = "          max-items-in-chart: 8\n"
_CFLITE_PR_PERMS = "    permissions:\n      actions: read\n      contents: read\n"
_CFLITE_BATCH_MODE = "          mode: batch\n          sanitizer: ${{ matrix.sanitizer }}\n"

HYGIENE_MUTATIONS = [
    (
        "bench.yml's pull-request gate job moved to the self-hosted pool",
        "bench.yml",
        lambda t: t.replace(_FIRST_HOSTED, _POOL, 1),
        "not a GitHub-hosted runner",
    ),
    (
        "cflite_pr.yml (pull_request only) moved to the self-hosted pool",
        "cflite_pr.yml",
        lambda t: t.replace(_FIRST_HOSTED, _POOL, 1),
        "not a GitHub-hosted runner",
    ),
    (
        "labeler.yml (pull_request_target) moved to the self-hosted pool",
        "labeler.yml",
        lambda t: t.replace(_FIRST_HOSTED, _POOL, 1),
        "not a GitHub-hosted runner",
    ),
    (
        "a soak.yml job given the private label",
        "soak.yml",
        lambda t: t.replace(_FIRST_HOSTED, "    runs-on: [self-hosted, Linux, X64, private]\n", 1),
        "`private` runner label",
    ),
    (
        # labeler.yml's group until it was keyed on the pull request: under
        # pull_request_target github.ref is the base branch for every pull
        # request, so the group is the constant labeler-labeler-refs/heads/main.
        "labeler.yml's group keyed on github.ref under pull_request_target",
        "labeler.yml",
        lambda t: t.replace(_LABELER_GROUP, "  group: labeler-${{ github.workflow }}-${{ github.ref }}\n", 1),
        "the same for every pull request",
    ),
    (
        "labeler.yml's group keyed on github.base_ref under pull_request_target",
        "labeler.yml",
        lambda t: t.replace(_LABELER_GROUP, "  group: labeler-${{ github.workflow }}-${{ github.base_ref }}\n", 1),
        "the same for every pull request",
    ),
    (
        "a group that names only the workflow, a constant per workflow",
        "labeler.yml",
        lambda t: t.replace(_LABELER_GROUP, "  group: labeler-${{ github.workflow }}\n", 1),
        "same for every run of the workflow",
    ),
    (
        # The shape that dropped a release tag's docs deploy: one pending run
        # per group, replaced by the next push to main.
        "docs.yml's deploy group without `queue: max`",
        "docs.yml",
        lambda t: t.replace(_DOCS_QUEUE, "", 1),
        "shared by the runs of every ref",
    ),
    (
        "docs.yml's deploy group cancelling the deploy in progress",
        "docs.yml",
        lambda t: t.replace(_DOCS_CANCEL, "      cancel-in-progress: true\n", 1),
        "shared by the runs of every ref",
    ),
    (
        "docs.yml's deploy group named after the workflow only, shared all the same",
        "docs.yml",
        lambda t: t.replace(_DOCS_QUEUE, "", 1).replace(
            "      group: docs-gh-pages\n", "      group: docs-${{ github.workflow }}\n", 1
        ),
        "shared by the runs of every ref",
    ),
    (
        "docs.yml's deploy group keyed on github.event_name, which is `push` for main and every tag",
        "docs.yml",
        lambda t: t.replace(_DOCS_QUEUE, "", 1).replace(
            "      group: docs-gh-pages\n", "      group: docs-${{ github.event_name }}\n", 1
        ),
        "shared by the runs of every ref",
    ),
    (
        # face7d3's docs.yml: the workflow-level group that was docs-gh-pages
        # for main and every tag, with no queue.
        "docs.yml's old workflow-level group with a `|| 'gh-pages'` fallback",
        "docs.yml",
        lambda t: t.replace(_DOCS_WORKFLOW_GROUP, _DOCS_OLD_GROUP, 1),
        "shared by the runs of every ref",
    ),
    (
        "a workflow-level `queue: max` beside a cancel-in-progress that is true for pull requests",
        "docs.yml",
        lambda t: t.replace(_DOCS_WORKFLOW_CANCEL, _DOCS_WORKFLOW_CANCEL + "  queue: max\n", 1),
        "workflow validation error",
    ),
    (
        # bench.yml's dashboard step as it was: the action's default
        # directory, inside mike's `dev` version.
        "bench.yml's dashboard with no benchmark-data-dir-path",
        "bench.yml",
        lambda t: t.replace(_BENCH_DIR, "", 1),
        "under dev/bench/",
    ),
    (
        "bench.yml's dashboard under the `latest` alias",
        "bench.yml",
        lambda t: t.replace(_BENCH_DIR, "          benchmark-data-dir-path: ./latest/bench\n", 1),
        "under latest/bench/",
    ),
    (
        "bench.yml's dashboard inside a release's version directory",
        "bench.yml",
        lambda t: t.replace(_BENCH_DIR, "          benchmark-data-dir-path: v1.2.0\n", 1),
        "under v1.2.0/",
    ),
    (
        "bench.yml's dashboard keeping every run",
        "bench.yml",
        lambda t: t.replace(_BENCH_CAP, "", 1),
        "no positive `max-items-in-chart`",
    ),
    (
        "bench.yml's dashboard with a cap of zero",
        "bench.yml",
        lambda t: t.replace(_BENCH_CAP, "          max-items-in-chart: \"0\"\n", 1),
        "no positive `max-items-in-chart`",
    ),
    (
        # integration.yml's expression before the runner was added to it.
        "integration.yml's INTEGRATION_PATHS without the files that run the suites",
        "integration.yml",
        lambda t: re.sub(
            r"(?m)^(          INTEGRATION_PATHS: ).*$",
            lambda m: m.group(1)
            + "'^(drivers/|conformance/|driverkit/|memory/|testkit/|internal/|wire/|dsn/|[^/]+\\.go$|go\\.mod$)'",
            t,
            count=1,
        ),
        "does not match hack/conformance.sh",
    ),
    (
        # The shape review 9 refused: the nightly job on main reading what any
        # pull-request run can upload.
        "cflite_batch.yml given a token",
        "cflite_batch.yml",
        lambda t: t.replace(
            "          fuzz-seconds: 3600\n",
            "          github-token: ${{ secrets.GITHUB_TOKEN }}\n          fuzz-seconds: 3600\n",
            1,
        ),
        "passes a `github-token`, which CFLITE_TOKENLESS forbids",
    ),
    (
        "cflite_batch.yml granted actions: read",
        "cflite_batch.yml",
        lambda t: t.replace(
            "    permissions:\n      contents: read\n    strategy:",
            "    permissions:\n      actions: read\n      contents: read\n    strategy:",
            1,
        ),
        "grants `actions: read` to a run_fuzzers job CFLITE_TOKENLESS",
    ),
    (
        "cflite_batch.yml's job renamed away from its CFLITE_TOKENLESS entry",
        "cflite_batch.yml",
        lambda t: t.replace("  batch-fuzz:\n", "  batch-fuzzing:\n", 1),
        "CFLITE_TOKENLESS names job `batch-fuzz`",
    ),
    (
        # The shape tt8-1 found: the required input left out.
        "cflite_pr.yml's run_fuzzers with no github-token",
        "cflite_pr.yml",
        lambda t: re.sub(r"(?m)^ +github-token: .*\n", "", t, count=1),
        "passes no `github-token`",
    ),
    (
        "cflite_pr.yml's job unable to download an artifact",
        "cflite_pr.yml",
        lambda t: t.replace(_CFLITE_PR_PERMS, "    permissions:\n      contents: read\n", 1),
        "without `actions: read`",
    ),
    (
        # The shape tt8-2 found: SARIF asked for and never uploaded.
        "cflite_batch.yml asking for SARIF it never uploads",
        "cflite_batch.yml",
        lambda t: t.replace(_CFLITE_BATCH_MODE, _CFLITE_BATCH_MODE + "          output-sarif: true\n", 1),
        "no later step uploads it",
    ),
    (
        "cflite_pr.yml granted security-events: write that nothing uses",
        "cflite_pr.yml",
        lambda t: t.replace(_CFLITE_PR_PERMS, _CFLITE_PR_PERMS + "      security-events: write\n", 1),
        "grants `security-events: write` and no step uploads SARIF",
    ),
    (
        # The shape tt8-3 found: a go.mod-only pull request started no run.
        "cflite_pr.yml's paths without go.mod",
        "cflite_pr.yml",
        lambda t: t.replace('      - "go.mod"\n', "", 1),
        "does not reach go.mod",
    ),
    (
        "cflite_pr.yml's paths without the build script",
        "cflite_pr.yml",
        lambda t: t.replace('      - ".clusterfuzzlite/**"\n', "", 1),
        "does not reach .clusterfuzzlite/build.sh",
    ),
    (
        # The shape tt10-1 found beside the names: run_fuzzers left on c++.
        "cflite_batch.yml's run_fuzzers with no language",
        "cflite_batch.yml",
        lambda t: t.replace("          language: go\n          fuzz-seconds: 3600\n", "          fuzz-seconds: 3600\n", 1),
        "runs as `language: c++` and its build_fuzzers built go",
    ),
]

# Shapes of the other workflows that must stay clean: what the queue rule must
# not refuse.
HYGIENE_CLEAN = [
    (
        "cflite_pr.yml's token spelled github.token",
        "cflite_pr.yml",
        lambda t: t.replace("github-token: ${{ secrets.GITHUB_TOKEN }}", "github-token: ${{ github.token }}", 1),
    ),
    (
        "cflite_pr.yml's job reading everything",
        "cflite_pr.yml",
        lambda t: t.replace(_CFLITE_PR_PERMS, "    permissions: read-all\n", 1),
    ),
    (
        "cflite_pr.yml's paths as a flow list",
        "cflite_pr.yml",
        lambda t: re.sub(
            r'(?m)^    paths:\n(?:      - "[^"]*"\n)+',
            '    paths: ["**.go", "go.mod", ".clusterfuzzlite/**"]\n',
            t,
            count=1,
        ),
    ),
    (
        # ClusterFuzzLite's documented upload, which the rule must accept.
        "cflite_batch.yml uploading the SARIF it asks for",
        "cflite_batch.yml",
        lambda t: t.replace(
            _CFLITE_BATCH_MODE,
            _CFLITE_BATCH_MODE
            + "          output-sarif: true\n"
            "      - uses: github/codeql-action/upload-sarif@486fec2a3ea2626afcd8c7e9208b4f515078dd7e\n"
            "        with:\n"
            "          sarif_file: cifuzz-sarif/results.sarif\n",
            1,
        ).replace("      contents: read\n    strategy:", "      contents: read\n      security-events: write\n    strategy:", 1),
    ),
    (
        "docs.yml's deploy group with its values quoted",
        "docs.yml",
        lambda t: t.replace(_DOCS_CANCEL + _DOCS_QUEUE, "      cancel-in-progress: 'false'\n      queue: \"max\"\n", 1),
    ),
    (
        "a workflow group whose fallback is a context, not a literal",
        "docs.yml",
        lambda t: t.replace(_DOCS_WORKFLOW_GROUP, "  group: docs-${{ github.head_ref || github.ref }}\n", 1),
    ),
    (
        "a per-ref workflow group beside a segment with an empty literal fallback",
        "docs.yml",
        lambda t: t.replace(
            _DOCS_WORKFLOW_GROUP,
            "  group: docs-${{ github.ref }}-${{ github.event_name == 'push' && 'push' || '' }}\n",
            1,
        ),
    ),
    (
        "bench.yml's dashboard in the default directory of a branch of its own",
        "bench.yml",
        lambda t: t.replace(_BENCH_DIR, "          gh-pages-branch: benchmark-data\n", 1),
    ),
    (
        "bench.yml's dashboard in a directory whose name only starts like a version",
        "bench.yml",
        lambda t: t.replace(_BENCH_DIR, "          benchmark-data-dir-path: \"devbench/go\"\n", 1),
    ),
]


# The fuzzer-name rule's table: each row rewrites .clusterfuzzlite/build.sh's
# naming line and names the words the problem has to contain.
_CFLITE_NAMING_LINE = re.compile(r'(?m)^(\s*)fuzzer=".*$')
CFLITE_NAME_MUTATIONS = [
    (
        # The name every nightly built from 2026-10-21 and run_fuzzers refused.
        "build.sh naming a fuzzer by its whole import path",
        lambda t: _CFLITE_NAMING_LINE.sub(lambda m: m.group(1) + 'fuzzer="$(echo "$pkg" | tr \'/\' \'_\')_$target"', t, count=1),
        "which run_fuzzers does not take for a fuzzer",
    ),
    (
        "build.sh naming every fuzzer alike",
        lambda t: _CFLITE_NAMING_LINE.sub(lambda m: m.group(1) + 'fuzzer="fuzzer"', t, count=1),
        "names both",
    ),
    (
        "build.sh with no naming line",
        lambda t: _CFLITE_NAMING_LINE.sub(lambda m: m.group(1) + 'name="$target"', t, count=1),
        "has 0 `fuzzer=` naming lines",
    ),
]


# The bot rule's own table. It needs no files: each row is the two configurations
# as text, so the rule is watched against shapes the repository has never had as
# well as the one it had.
_DB_REAL = "version: 2\nupdates:\n  - package-ecosystem: gomod\n  - package-ecosystem: github-actions\n"
_RN_ON = '{"extends": ["config:recommended"]}'
_RN_OFF = '{"enabled": false, "extends": ["config:recommended"]}'
_RN_SPLIT = '{"enabled": true, "enabledManagers": ["npm"]}'
_RN_GOMOD = '{"enabled": true, "enabledManagers": ["gomod"]}'

BOT_MUTATIONS = [
    ("both bots enabled, Renovate unrestricted", _DB_REAL, _RN_ON, "BOTH enabled"),
    ("both bots enabled, Renovate restricted to gomod", _DB_REAL, _RN_GOMOD, "BOTH enabled"),
    ("a dependabot.yml with no package-ecosystem", "version: 2\nupdates: []\n", _RN_OFF,
     "could not read it"),
    ("a renovate.json that is not JSON", _DB_REAL, "{not json", "could not read it"),
]

BOT_CLEAN = [
    ("Renovate disabled, which is this repository's shape", _DB_REAL, _RN_OFF),
    ("a genuine split: Renovate restricted to an ecosystem dependabot does not name",
     _DB_REAL, _RN_SPLIT),
]


# The perf-critical label rule's own table, against the real .github/labeler.yml
# and hack/perf-critical.txt: which file a row mutates, how, and what the rule
# must then say.
LABEL_MUTATIONS = [
    (
        "a perf-critical path the label does not reach",
        "labeler",
        lambda t: t.replace('          - "internal/wire/**"\n', "", 1),
        "does not reach internal/wire",
    ),
    (
        # The shape the label had: eight directories and the root's hot files.
        "the label's old eight-directory list",
        "labeler",
        lambda t: re.sub(
            r'(?m)^          - "internal/(?!engine/|queue/|wait/|timer/|dispatch/|mwchain/)[a-z]+/\*\*"\n', "", t
        ),
        "does not reach internal/settlement",
    ),
    (
        "a path added to perf-critical.txt and not to the label",
        "critical",
        lambda t: t + "internal/newhotpath\n",
        "does not reach internal/newhotpath",
    ),
    (
        "a glob that reaches the directory's own files and not its subpackages",
        "labeler",
        lambda t: t.replace('          - "internal/engine/**"\n', '          - "internal/engine/*"\n', 1),
        "does not reach internal/engine",
    ),
    (
        "no perf-critical label at all",
        "labeler",
        lambda t: t.replace('"perf-critical":', '"perf":', 1),
        "declares no `perf-critical` label",
    ),
    (
        # The shape tt7-2 found: the gate keyed on a label labeler.yml adds
        # with the GITHUB_TOKEN, whose `labeled` event starts no run.
        "bench.yml's gate keyed on the perf labels again",
        "bench",
        lambda t: t.replace(
            "    if: github.event_name == 'pull_request'\n",
            "    if: github.event_name == 'pull_request' && (contains(github.event.pull_request.labels.*.name, 'perf') "
            "|| contains(github.event.pull_request.labels.*.name, 'perf-critical'))\n",
            1,
        ),
        "reads the pull request's labels",
    ),
    (
        "bench.yml's gate with no step deciding from the change",
        "bench",
        lambda t: re.sub(r"(?m)^.*gate-parity\.py --touched .*\n", "", t, count=1),
        "does not decide from the change",
    ),
    (
        "bench.yml's deciding step only a comment",
        "bench",
        lambda t: re.sub(r"(?m)^(\s*)(.*gate-parity\.py --touched .*)\n", r"\1# \2\n", t, count=1),
        "does not decide from the change",
    ),
    (
        # A move out of internal/wire listed by its new path only.
        "bench.yml's change listed with rename detection on",
        "bench",
        lambda t: t.replace("--name-only --no-renames", "--name-only", 1),
        "no --no-renames",
    ),
    (
        # The shape tt8-4 found: the root as six hot files, while the gate
        # times mq.Chain (handler.go), PublishAsync (async.go) and the hooks.
        "the root package as its six hot files",
        "labeler",
        lambda t: t.replace(
            '          - "*.go"\n',
            "".join(f'          - "{f}"\n' for f in ("run.go", "lanes.go", "publisher.go", "consumer.go", "delivery.go", "headers.go")),
            1,
        ),
        "do not reach handler.go",
    ),
    (
        "budgets.yaml left out",
        "labeler",
        lambda t: t.replace('          - "benchmarks/budgets.yaml"\n', "", 1),
        "do not reach benchmarks/budgets.yaml",
    ),
    (
        "a gated package left out",
        "labeler",
        lambda t: t.replace('          - "middleware/**"\n', "", 1),
        "do not reach middleware/bench_test.go",
    ),
]

# What `make gate-if-touched` gates, for the rows above: the hunter's seven
# paths of tt8-4 and one of each other kind. ci-parity passes the real list,
# from `hack/gate-if-touched.sh --which pr`.
GATED_SAMPLE = [
    "handler.go",
    "async.go",
    "hooks.go",
    "bench_publish_test.go",
    "new-file.go",
    "middleware/bench_test.go",
    "benchmarks/hooks/hooks.go",
    "benchmarks/budgets.yaml",
    "benchmarks/cmd/benchgate/main.go",
    "benchmarks/internal/budgets/budgets.go",
    "hack/benchgate.sh",
    "driverkit/offset/tracker.go",
    "internal/wire/encode.go",
]

# What `--touched` makes of a changed path, against the real labeler.yml:
# the gate runs when any path is True.
TOUCHED_CASES = [
    ("internal/wire/encode.go", True),
    ("internal/engine/sub/x.go", True),
    ("memory/broker.go", True),
    ("run.go", True),
    ("handler.go", True),
    ("middleware/bench_test.go", True),
    ("benchmarks/budgets.yaml", True),
    ("benchmarks/overhead/overhead.go", False),
    ("drivers/kafka/run.go", False),
    ("docs/index.md", False),
    ("internal/fuzzutil/fuzzutil.go", False),
]

LABEL_CLEAN = [
    (
        "a glob wider than the path",
        "labeler",
        lambda t: t.replace('          - "internal/wire/**"\n', '          - "internal/**"\n', 1),
    ),
    (
        "the label's globs as an inline list",
        "labeler",
        lambda t: re.sub(
            r'(?m)^      - any-glob-to-any-file:\n((?:          - "[^"]*"\n)+)',
            lambda m: "      - any-glob-to-any-file: ["
            + ", ".join(re.findall(r'"[^"]*"', m.group(1)))
            + "]\n",
            t,
            count=1,
        ),
    ),
]


def check_all(text, path):
    """The gate's five wiring rules, rule 6, and the every-workflow rules.

    This is what the command line and the self-test both drive, so a rule that is
    watched failing here is a rule `make ci-parity` runs, and the reverse.
    """
    return check(text, path) + hygiene(text, path)


def selftest(path):
    with open(path, encoding="utf-8") as f:
        text = f.read()
    ok = fails = 0
    clean = check_all(text, path)
    if clean:
        fails += 1
        print(f"  FAIL  the unmutated {path} reports a problem", file=sys.stderr)
        for p in clean:
            print(f"        {p}", file=sys.stderr)
    else:
        ok += 1
        print(f"  ok    the unmutated {path} is clean")
    for name, mutate, want in MUTATIONS:
        mutated = mutate(text)
        if mutated == text:
            fails += 1
            print(
                f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing",
                file=sys.stderr,
            )
            continue
        found = check_all(mutated, path)
        if any(want in p for p in found):
            ok += 1
            print(f"  ok    {name}")
        else:
            fails += 1
            print(f"  FAIL  {name}: no problem containing {want!r}; got {found}", file=sys.stderr)
    for name, mutate in CLEAN:
        mutated = mutate(text)
        if mutated == text:
            fails += 1
            print(
                f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing",
                file=sys.stderr,
            )
            continue
        found = check_all(mutated, path)
        if found:
            fails += 1
            print(f"  FAIL  {name}: must stay clean, got {found}", file=sys.stderr)
        else:
            ok += 1
            print(f"  ok    {name} (stays clean)")
    for name, base, mutate, want in HYGIENE_MUTATIONS:
        other = os.path.join(os.path.dirname(path), base)
        with open(other, encoding="utf-8") as f:
            original = f.read()
        mutated = mutate(original)
        if mutated == original:
            fails += 1
            print(
                f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing",
                file=sys.stderr,
            )
            continue
        clean = hygiene(original, other)
        found = hygiene(mutated, other)
        if clean:
            fails += 1
            print(f"  FAIL  {name}: the unmutated {other} reports a problem: {clean}", file=sys.stderr)
        elif any(want in p for p in found):
            ok += 1
            print(f"  ok    {name}")
        else:
            fails += 1
            print(f"  FAIL  {name}: no problem containing {want!r}; got {found}", file=sys.stderr)
    for name, base, mutate in HYGIENE_CLEAN:
        other = os.path.join(os.path.dirname(path), base)
        with open(other, encoding="utf-8") as f:
            original = f.read()
        mutated = mutate(original)
        if mutated == original:
            fails += 1
            print(
                f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing",
                file=sys.stderr,
            )
            continue
        found = hygiene(mutated, other)
        if found:
            fails += 1
            print(f"  FAIL  {name}: must stay clean, got {found}", file=sys.stderr)
        else:
            ok += 1
            print(f"  ok    {name} (stays clean)")
    build_sh = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(path))), ".clusterfuzzlite", "build.sh")
    with open(build_sh, encoding="utf-8") as f:
        real_build = f.read()
    clean = cflite_names(real_build, build_sh)
    if clean:
        fails += 1
        print(f"  FAIL  the unmutated {build_sh} reports a problem: {clean}", file=sys.stderr)
    for name, mutate, want in CFLITE_NAME_MUTATIONS:
        mutated = mutate(real_build)
        if mutated == real_build:
            fails += 1
            print(f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing", file=sys.stderr)
            continue
        found = cflite_names(mutated, build_sh)
        if any(want in p for p in found):
            ok += 1
            print(f"  ok    {name}")
        else:
            fails += 1
            print(f"  FAIL  {name}: no problem containing {want!r}; got {found}", file=sys.stderr)
    for name, db, rn, want in BOT_MUTATIONS:
        found = bots(db, rn, ".github/dependabot.yml", "renovate.json")
        if any(want in p for p in found):
            ok += 1
            print(f"  ok    {name}")
        else:
            fails += 1
            print(f"  FAIL  {name}: no problem containing {want!r}; got {found}", file=sys.stderr)
    for name, db, rn in BOT_CLEAN:
        found = bots(db, rn, ".github/dependabot.yml", "renovate.json")
        if found:
            fails += 1
            print(f"  FAIL  {name}: must stay clean, got {found}", file=sys.stderr)
        else:
            ok += 1
            print(f"  ok    {name} (stays clean)")
    github = os.path.dirname(os.path.dirname(path))
    label_files = {
        "labeler": os.path.join(github, "labeler.yml"),
        "critical": os.path.join(os.path.dirname(github), "hack", "perf-critical.txt"),
        "bench": os.path.join(github, "workflows", "bench.yml"),
    }
    real = {}
    for which, p in label_files.items():
        with open(p, encoding="utf-8") as f:
            real[which] = f.read()

    def labels_of(texts):
        return labels(
            texts["labeler"], texts["critical"], label_files["labeler"], label_files["critical"],
            texts["bench"], label_files["bench"], GATED_SAMPLE,
        )

    def labels_after(which, mutate):
        texts = dict(real)
        texts[which] = mutate(real[which])
        if texts[which] == real[which]:
            return None
        return labels_of(texts)

    clean = labels_of(real)
    if clean:
        fails += 1
        print(f"  FAIL  the unmutated {label_files['labeler']} reports a problem: {clean}", file=sys.stderr)
    for path, want in TOUCHED_CASES:
        got = touched(real["labeler"], [path]) == [path]
        if got == want:
            ok += 1
            print(f"  ok    --touched {'matches' if want else 'leaves'} {path}")
        else:
            fails += 1
            print(f"  FAIL  --touched {'left' if want else 'matched'} {path}", file=sys.stderr)
    for name, which, mutate, want in LABEL_MUTATIONS:
        found = labels_after(which, mutate)
        if found is None:
            fails += 1
            print(f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing", file=sys.stderr)
        elif any(want in p for p in found):
            ok += 1
            print(f"  ok    {name}")
        else:
            fails += 1
            print(f"  FAIL  {name}: no problem containing {want!r}; got {found}", file=sys.stderr)
    for name, which, mutate in LABEL_CLEAN:
        found = labels_after(which, mutate)
        if found is None:
            fails += 1
            print(f"  FAIL  {name}: the mutation changed nothing, so the row proves nothing", file=sys.stderr)
        elif found:
            fails += 1
            print(f"  FAIL  {name}: must stay clean, got {found}", file=sys.stderr)
        else:
            ok += 1
            print(f"  ok    {name} (stays clean)")
    print(
        f"gate-parity: {ok} passed, {fails} failed "
        f"({len(MUTATIONS)} mutations that must be caught, "
        f"{len(CLEAN)} shapes that must stay clean, "
        f"{len(HYGIENE_MUTATIONS)} mutations of the other workflows, "
        f"{len(HYGIENE_CLEAN)} shapes of the other workflows that must stay clean, "
        f"{len(CFLITE_NAME_MUTATIONS)} fuzzer-name mutations, "
        f"{len(BOT_MUTATIONS)} bot-config mutations, "
        f"{len(BOT_CLEAN)} bot-config shapes that must stay clean, "
        f"{len(LABEL_MUTATIONS)} perf-critical label mutations, "
        f"{len(LABEL_CLEAN)} label shapes that must stay clean, "
        f"{len(TOUCHED_CASES)} changed paths --touched must sort)"
    )
    return fails == 0


def main(argv):
    if argv and argv[0] == "--selftest":
        path = argv[1] if len(argv) > 1 else ".github/workflows/ci.yml"
        sys.exit(0 if selftest(path) else 1)
    # `--hygiene <path>...` is the every-workflow half: the rules that do not
    # depend on a `gate` job, so they can be asked of all fourteen files. Exits 0
    # like every other mode here -- the caller owns the verdict, for the reason
    # the module docstring gives.
    if argv and argv[0] == "--hygiene":
        for path in argv[1:]:
            with open(path, encoding="utf-8") as f:
                for p in hygiene(f.read(), path):
                    print(p)
        return
    # `--cflite-names <build.sh>`: the names build.sh gives its fuzzers are
    # ones ClusterFuzzLite's run_fuzzers finds. Same exit-0 contract.
    if argv and argv[0] == "--cflite-names":
        build_path = argv[1] if len(argv) > 1 else ".clusterfuzzlite/build.sh"
        with open(build_path, encoding="utf-8") as f:
            for p in cflite_names(f.read(), build_path):
                print(p)
        return
    # `--bots <dependabot.yml> <renovate.json>`: two dependency bots over one
    # dependency. Same exit-0 contract as every other mode.
    if argv and argv[0] == "--bots":
        db_path = argv[1] if len(argv) > 1 else ".github/dependabot.yml"
        rn_path = argv[2] if len(argv) > 2 else "renovate.json"
        with open(db_path, encoding="utf-8") as f:
            db = f.read()
        with open(rn_path, encoding="utf-8") as f:
            rn = f.read()
        for p in bots(db, rn, db_path, rn_path):
            print(p)
        return
    # `--labels <labeler.yml> <perf-critical.txt> <bench.yml> [<gated-paths>]`:
    # the globs bench.yml's regression gate matches reach every perf-critical
    # path and every path in the gated-paths file (one per line, what
    # `hack/gate-if-touched.sh --which pr` prints), and the gate decides from
    # them. Same exit-0 contract as every other mode.
    if argv and argv[0] == "--labels":
        labeler_path = argv[1] if len(argv) > 1 else ".github/labeler.yml"
        critical_path = argv[2] if len(argv) > 2 else "hack/perf-critical.txt"
        bench_path = argv[3] if len(argv) > 3 else ".github/workflows/bench.yml"
        with open(labeler_path, encoding="utf-8") as f:
            labeler = f.read()
        with open(critical_path, encoding="utf-8") as f:
            critical = f.read()
        with open(bench_path, encoding="utf-8") as f:
            bench = f.read()
        gated = None
        if len(argv) > 4:
            with open(argv[4], encoding="utf-8") as f:
                gated = [line.strip() for line in f if line.strip()]
        for p in labels(labeler, critical, labeler_path, critical_path, bench, bench_path, gated):
            print(p)
        return
    # `--touched <labeler.yml>`: the changed paths on stdin that the
    # `perf-critical` globs match, one per line. Not a lint, so not the exit-0
    # contract: a label it cannot read exits 1, and bench.yml's step fails
    # rather than skipping the gate.
    if argv and argv[0] == "--touched":
        labeler_path = argv[1] if len(argv) > 1 else ".github/labeler.yml"
        with open(labeler_path, encoding="utf-8") as f:
            labeler = f.read()
        paths = [line.strip() for line in sys.stdin if line.strip()]
        matched = touched(labeler, paths)
        if matched is None:
            print(f"{labeler_path} declares no `{PERF_CRITICAL_LABEL}` label with an any-glob-to-any-file list", file=sys.stderr)
            sys.exit(1)
        for p in matched:
            print(p)
        return
    path = argv[0] if argv else ".github/workflows/ci.yml"
    with open(path, encoding="utf-8") as f:
        text = f.read()
    for p in check_all(text, path):
        print(p)


main(sys.argv[1:])
