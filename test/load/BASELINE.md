# Local live-updates load baseline

## Current regression contract

The harness now rejects the historical freeze: median watched/control turn time
must stay below 10×, rather than reproduce at least 10× slowdown. It no longer
requires watched loop lag to reach 500 ms. The unchanged S5 bars still require
at most 1.2× slowdown, streaming max lag below 50 ms, streaming p99 below 20 ms,
and no more than 10 ms added p99 over the control. Passing the freeze guard
alone does not qualify these stricter requirements. The control-health, S2
context, S3 sibling-read, S4 bytes/CPU, slow-reader, memory and S6 wait bars
remain.

This resumes the unmerged measurement corrections from PR #974 (`5d153c6763`,
`e104c799f8`); that PR was closed without a qualifying quiet-host run. Its
results are historical evidence, not this candidate's acceptance.

Streaming p99 is the larger of the base's native 10 ms event-loop-monitor p99
(minus 10 ms) and a uniform-delay model of the 5 ms intervals. For an interval
with elapsed time `e`, let `L = max(0, e - 5)`. The interval contributes
`min(e, 5)` ms at zero delay and `L` ms distributed uniformly over `(0, L]`. The
model chooses the smallest nonnegative `x` for which
`sum(max(0, L - x)) <= 0.01 * sum(e)`. It does not assign the whole interval to
its maximum lag. Native added p99 is bounded by 10 ms against the native
control, and the native control must itself remain measurable. Maximum lag still
includes the closing interval, independently of p99.

The native streaming monitor starts at the streaming boundary and stops at the
last delta. Its independently observed coverage may miss only the measured
closing interval plus two 10 ms boundary intervals; coverage beyond the window
plus 20 ms fails too. The former 90% streaming check is removed: summing manual
intervals through the final delta made that check nearly tautological. The
separate whole-turn native monitor and its original coverage guard remain.

Consumed SSE is decoded through Effect's SSE parser and Session-wire's public
frame decoder. A reset can span chunks or exceed the former 512-character
substring window. The slow reader feeds only its consumed 1 KiB/s into the
parser; merely pulling a large chunk does not count it as consumed. The receipt
separately reports whether a reset was produced and how many bytes the slow
subscription serialized, so failure to produce a reset is distinguishable from
incomplete consumption of one.

The S2 comparison revision is `a43f1b4113eed3845194825683161640e889ddd1`: it
contains S2 (`cfc3763c77`) and S0 (`2cd07853cd`), before S3 (`e950c05d74`) and
S4 (`b4cda88929`, followed by `09a5a6c6a1`). The new lane starts at Integration
`ec733d214e`; both S3 and S4 are ancestors. Measurements must run on hel1
through one `HEAVY_CLASS=other agent-heavy` call, at default workload sizes,
with one-minute load below 16. Admission alone does not qualify a run whose load
subsequently rises; sampled load belongs beside the result. Wait for a quiet
host outside the scheduler grant. A diagnostic run may finish on a busy host,
but cannot qualify the performance bars. Never nest `heavy-slot.sh` or hold a
heavy slot while waiting for quiet; run a bounded test command that exits.

Frame-byte accounting reuses the real feed's cached `encodeSessionFrame` payload
size and adds only SSE envelope bytes. It does not stringify and encode the
entire payload a second time inside the measured watcher callback.

## Diagnostic receipt (2026-12-02)

Candidate `dfa75d371cd9a68c445179f96a959dd0a3580bab`, based on Integration
`19076a93be`, ran the full default workload through one `agent-heavy` call.
Admission load was 27.34 and the maximum sampled load was 38.32, so this is
**not a qualifying performance run**. Ten tests passed; the main test failed its
hard zero-watcher health check (608.30 ms, required below 500 ms). This stopped
the subsequent soft S2–S6 assertions; their metrics are observations, not
passing assertion receipts.

| Trial | Watched/control ratio | Control max lag (ms) | Watched streaming max (ms) | Reset produced / consumed |
| ----- | --------------------: | -------------------: | -------------------------: | ------------------------- |
| 1     |                 0.905 |               712.44 |                     571.78 | no / no                   |
| 2     |                 1.407 |               386.15 |                     470.27 | no / no                   |
| 3     |                 1.357 |               608.30 |                     538.45 | no / no                   |

S3 sibling replay reads were zero. S4 CPU ratio to linear was 0.752, and the
separate byte probe serialized 2,176,246 bytes against a 3,393,737-byte budget.
The median pair was trial 3; its streaming p99 was 15.51 / 20.07 ms for control
/ watched. The numeric performance bars remain unchanged and require a quiet
rerun.

The short default reply produced no reset in any trial or the separate byte
probe. The accepted durable-owners ADR requires recovery **upon overflow**; a
slow reader alone does not establish that the coalesced feed overflowed. The
load command now also runs `session-progress-continuity.test.ts`, which crosses
the 256-frame backlog with more than 1.1 MB of progress and requires a reset
followed by continuous appends. This replaces the short workload's unconditional
reset assertion without removing overflow recovery coverage. The slow reader
still runs at 1 KiB/s and its consumption, reset observations, RSS and latency
remain measured. The load config serializes its test files so forced-overflow
allocation cannot overlap the performance workload, even when the runner allows
multiple workers. This revised load command has not yet been verified by this
receipt.

The same scheduler grant then ran S2 `a43f1b4113` with only the new freeze guard
substituted. All default trials completed: slowdown ratios were 48.365, 62.013
and 25.647. The median failed the named `<10` freeze assertion at 48.365. S3
replay reads (2) and S4 CPU ratio (1.780) also failed their bars; seven tests
passed and three failed. Duration was 1,182.04 seconds. Maximum sampled load was
46.29, so this confirms diagnostic rejection only, not the required quiet-host
comparison.

## Historical freeze reproduction (2026-10-25)

`HEAVY=/nonexistent/load-proof pnpm --dir packages/shiitake load:live-updates`
on `test/live-updates-load-harness`, 2026-10-25. Three independent invocations,
each with three fresh zero-watcher/watched pairs. All exit 1. Under the
superseded absolute-control rule, invocation 1 stopped at a zero-watcher p99
above the S5 bar; that is not a failure under the current relative-control rule.
This is not a PASS or a production timing claim. The future-slice S2–S6 bars are
red where evaluated; S3 and the draining S4 CPU probe are red in all three
invocations. `LIVE_UPDATES_S0` reports all nine pairs and
`LIVE_UPDATES_S0_MEDIAN` selects each invocation's median slowdown pair. These
numbers predate the CTO's control-rule correction below; they remain historical
measurements, not an acceptance verdict under the new rule.

Both phases used **fresh**, separate memoryHost groups: one parent and eight
sub-agent Agents, with 900 real Woodstock rows and about 4.18 MB of history per
Session. Five sub-agents streamed 200 KB thinking and 50 KB text in
eight-character deltas, yielding a real event-loop turn between chunks. Each
phase injected 20 Mule-shaped tool-tail updates per streaming reply into the
real progress producer. The watched phase ran eight real `agents.wait` calls
with 15 s timeouts, three TUI-style watches (each taking one `limit=200`
snapshot), two additional SSE watches and one reader throttled to 1 KiB/s. The
full 8 × 20-cycle S6 case is **not** exercised here.

The timed turn ends as soon as all eight terminals arrive, **before** the
harness's eight `settle` snapshot/context reads. Histograms are created after
setup, primed on an on-time 10 ms timer, and required to cover at least 90% of
each timed turn (`count × mean ≥ 0.9 × turn duration`). Whole-turn lag includes
run-start product work; S5 lag instead covers the STREAMING window from all five
replies' first deltas to their last delta. The original run required the control
to meet S5's streaming bar as a hard S0 assertion. Decision `sm:f1f2f970073e`
replaced that rule: record zero-watcher streaming p99, then require watched
streaming p99 ≤ control p99 + 10 ms on the median pair. The fixed 10 ms
allowance tests added watcher overhead without treating this host's unloaded
timer latency as a product failure. Both streaming histograms must contain
samples covering ≥90% of their streaming windows; the control's reported p99
must be >0 and <50 ms. This <50 ms ceiling is a **harness-health bound**, not
the S5 <20 ms control bar: a stalled or empty control would conceal watcher
overhead in the relative check. The bound is 50 ms because that is S5's own
max-lag bar for the watched run and about twice the highest control p99 recorded
on this machine (27.1 ms, below): a control whose worst 1% of ticks already lag
that much is too noisy to measure watcher overhead against. S5's design-set <50
ms max and <20 ms p99 absolute bars remain on the watched run, as soft
future-slice assertions. The reported histogram lag subtracts its 10 ms tick.

| Invocation | Pair slowdown ratios | Median zero / watched turn (ms) | Whole-turn histogram max zero / watched (ms) | Streaming max zero / watched (ms) | Streaming p99 zero / watched (ms) | Histogram samples zero / watched |
| ---------- | -------------------- | ------------------------------: | -------------------------------------------: | --------------------------------: | --------------------------------: | -------------------------------: |
| 1          | 48.18, 52.83, 52.10  |                  1,581 / 82,355 |                                  232 / 1,127 |                      41.3 / 366.5 |                   **27.1** / 28.3 |                      123 / 6,605 |
| 2          | 54.25, 52.09, 53.53  |                  1,546 / 82,743 |                                  222 / 1,104 |                      34.2 / 377.4 |                       19.3 / 28.5 |                      122 / 6,646 |
| 3          | 54.01, 54.63, 52.29  |                  1,523 / 82,231 |                                  231 / 1,101 |                      28.6 / 381.7 |                        7.6 / 27.3 |                      123 / 6,618 |

All nine pairs exceeded the ≥10× S0 slowdown. The zero-watcher streaming
control's max stayed under 50 ms in all three median pairs, but invocation 1's
p99 (27.1 ms) violated the <20 ms S5 reachability bar. The other two median
controls met both bars; the individual zero-watcher p99 values range from 7.6 to
27.1 ms. The watched streaming max and p99 bars are red. All whole-turn
histograms covered 99–100% of their timed windows. Streaming-window sample
counts and coverage were not recorded in these historical runs.

| Invocation | Server SSE bytes after snapshots | Snapshot bytes | Context reads zero / watched | SQLite statements zero / watched | Watched RSS growth (MiB) | Wait progress frames | Slow reader consumed bytes / reset | S4 CPU ratio to 2× |
| ---------- | -------------------------------: | -------------: | ---------------------------: | -------------------------------: | -----------------------: | -------------------: | ---------------------------------: | -----------------: |
| 1          |                       36,104,685 |      2,681,033 |                     16 / 145 |                1,560 / 1,412,785 |                      9.9 |                  188 |                        81,108 / no |               1.66 |
| 2          |                       36,104,009 |      2,681,033 |                     16 / 145 |                1,560 / 1,412,783 |                     19.3 |                  188 |                        83,702 / no |               1.65 |
| 3          |                       36,104,242 |      2,680,999 |                     16 / 145 |                1,560 / 1,412,780 |                     60.2 |                  188 |                        80,764 / no |               1.65 |

The fast clients count consumed SSE wire bytes. The slow client's
`mode=subscribe` iterator is wrapped at the server's frame boundary, **not**
just `watch`: its produced frames now count toward server bytes even if it has
not pulled them yet. The separately reported 1 KiB/s client's _consumed_ bytes
are not substituted for server bytes. Snapshot allowance is one bounded snapshot
per TUI reader. S2 compares watched-minus-zero context reads per Session; the
unchanged parent still gets 2 extra reads. A focused S3 sibling job-transition
check finds 2 replay reads (bar 0).

The S4 CPU probe measures 250 KB versus 500 KB **with one real SSE reader
draining the whole-text progress frames**. Its ratio to linear is 1.65–1.66 (bar
≤1.2), so S4 is red; the earlier no-reader green result measured missing
serialization work. The S4 byte bar is also red. S5's slow-client reset and
slowdown bars are red; within-phase RSS happened to pass. The partial S6
wait-progress bar is red. The future-slice assertions use `expect.soft` so a
genuine S0 proof can expose all slice costs. In the first historical invocation,
the **retired** absolute-control assertion stopped further slice assertions for
its median pair. Now missing/undercovered streaming samples or a control p99
outside (0, 50) ms are hard S0 failures, not soft S5 verdicts.

**Unowned product cost / design-owner decision needed:** at run start, eight
sub-agent runs each synchronously read their entire kept context window in one
reconcile tick (`readRunContextRows`), about 25 ms each. This burst occurs with
zero watchers and is not a watcher-stack regression. S2 caches the context
figure for read/watch/reset but does not remove these reads; none of S1–S7
currently owns spreading or avoiding the burst. **Which slice owns this cost?**
The sporadic zero-watcher streaming p99 >20 ms meant that S5 reachability was
not a stable proof under the original absolute control bar. The CTO subsequently
ruled that the zero-watcher phase is a measured baseline, not an absolute <20 ms
gate; watcher overhead uses baseline + 10 ms while the watched absolute S5 bars
stay in place. This does not make the future-slice assertions green.

One fresh default-size zero-watcher/watched pair with `LOAD_TRIALS=1` measured
streaming p99 at 17.607 / 47.115 ms: the watched value exceeds its relative
limit of 27.607 ms by 19.508 ms. Its watched absolute p99 (<20 ms) and max (<50
ms; observed 447.577 ms) also fail. This is an expected red future-slice
verdict, not an S0 control failure. The pair reproduced 66.82× turn slowdown;
the S3 and S4 probes and other future-slice assertions also remained red.

S1 hung-provider deadlines, the full S6 8 × 20 no-snapshot/no-context form, and
S7 TUI behavior belong to their separate slices and are **not** claimed by this
S0 load case. Retained Woodstock laws 30, 32 and 36 run as separate focused
tests. No product migration, deployment or publication was performed.

## Quiet-host qualification after the streaming-cost fix

All acceptance runs use the default 150-history-turn workload, three trials, and
no LOAD_* overrides. Host one-minute load is sampled every 30 seconds and must
remain below 16. Jobs run directly under one finite
`HEAVY_CLASS=other /home/levi/bin/agent-heavy` grant; the superseded
`heavy-slot.sh` command above is historical only.

The original #1856 head `2183e9f7ddc7dc14c0321a6aee5f577535afbe43` failed on a
quiet host: median watched streaming maximum 366.195903 ms (required <50 ms),
watched/control slowdown 1.6591836027642437× (required ≤1.2×), host load maximum
4.714355469. This was a real measured failure, not a busy-host qualification.

Source provenance identifies whole-context footer preparation introduced by
`2070008d86328209898fad03e513001763603ad3`, eager live ancestry reads from
`70b862cebc514adb17220c468749e791d5834c7f`, and inline shared-producer wake
projection from `f8ba2079addb87ff526b4c6e675d4099424e411e`. The runtime fix
bounds immutable completed-row reuse, keeps live reads within the cursor range,
short-circuits absent indexed preferences, and yields before coalescing durable
bursts. It changes no performance or functional allowance.

An exclusive first-bad merge after S3/S4 cannot be established: the exact S3/S4
Integration entry `ed16ac39aac3c916cd6c913e9212800152130eee` fails endpoint
qualification too. At host maximum 11.056640625 its raw median streaming maximum
is 295.679167 ms and slowdown 1.337913783×, but the hard whole-turn coverage
guard fails first (2948.804608 ms covered versus 2949.9655842 ms required in
trial 1). Subsequent S5 assertions are not reached. The expensive footer path
predates that entry. These are source-provenance commits and measured owner
paths, not a fabricated exclusive timing culprit.

The unchanged S2 negative control remains valid:
`a43f1b4113eed3845194825683161640e889ddd1`, default three trials, host maximum
15.794433594 across 28 samples, exits 1 at the new <10× freeze regression guard
with median 47.52106634033096× slowdown. Its old producer is unchanged; only the
reversed guard and retired ≥500 ms reproduction expectation differ. Receipt:
`.botanical/load-rebaseline/direct-6-s2.log`. This historical negative control
is not rerun merely for neutral transport import adaptations in the current
harness.

The fix-only candidate `c3f740b0388ea856e6f29980024a2f30509dc505` passes the
frozen #1856 harness with four neutral transport import/creator adaptations:
13/13 tests including both forced-overflow continuity tests, 428.92 s, host
maximum 14.7421875. Median streaming maximum 31.798463 ms, p99 13.595839 ms,
slowdown 1.028398075×, RSS growth 15,142,912 bytes, zero sibling replay reads.
All three raw max/slowdown pairs pass: 31.798463 ms / 1.028398075×, 40.121535 ms
/ 0.993698013×, 39.204031 ms / 1.186763573×. This is separate from the
maintained-command qualification of the combined #1856 head recorded below.

The first maintained-command fix attempt at
`6b67ac92c67cefd42c5d8e58cc78f6a965648aa4` still failed: selected 58.963135 ms
lag / 1.123401870× slowdown, host maximum 13.1845703125. Profiling one 61.65 ms
interval attributed 56.05 ms to Effect interruption cause hashing (GC 3.6 ms).
Mule started and canceled a timeout race per Pi event. The default caller was
introduced by `86e5cb2b111687df1599b196277bbd4d9c4bf318`; the optional pattern
originated in `7cc793cf8639f4a6e59d1f2fe3a26f3426e7a96e`. Both predate S3/S4.
Fix `7241405a0bb5fb6eee342dff2365a6b74e200f21` keeps one monotonic sleeping
monitor per attempt, preserving deadline bounds, listener settlement/failure,
external cancellation, partial output and cleanup. The Clock-cost test failed at
304 sleeps for 300 deltas and now enforces at most three.

The next maintained run at `3435c5113d5b6573e4cac5a19d2a93c4439d31c7` fixed lag
but still failed slowdown: selected 15.007568 ms / 1.2016264242953276× (limit
≤1.2×), host maximum 11.41064453125. Its raw pairs were 15.007568 /
1.201626424×, 16.857957 / 1.224581434×, and 11.927331 / 1.162650158×. The
passing third trial is not substituted for the selected median.

A watched profile then found repeated SQL preparation in `readSessionActivity`
(about 67 ms, including 29 ms model-choice reads): progress-only hints reread
persisted retry, tool-intent and model-choice facts. The raw-fact owner came
from `e0168eba570b570eaf87c6d9c2ed0460fee27dcd`; shared projection from
`f8ba2079addb87ff526b4c6e675d4099424e411e`. The raw-fact owner predates S3/S4;
shared projection enters later. Fix `0befd9f2f6` reuses only these stored facts
for progress on the same live run; durable hints invalidate them. Queue,
cancellation, compaction, tool output and deltas remain fresh. The public-feed
test failed at three repeated queries and now requires zero, fresh compaction
and a durable model-choice refresh. No budget or measurement change accompanies
these runtime fixes.

Source ancestry across the 2,254 first-parent entries from the S3/S4 endpoint to
`cb4c52c4dc` places shared-feed introduction at
`139eb5b0811448f63b0fdf538bdc3371a616a07e` and shared ancestry at
`b7c80f5236aac0750deb6c200970d3e7ef949115`. This binary search establishes
source entry, not an exclusive first-bad timing verdict.

### Superseded equal-sample qualification — 2026-12-03

These receipts used the equal-sample 5 ms p99 subsequently rejected by Opus.
They are historical measurements, not acceptance for the corrected sampler.

Qualification PASS at `efe887c63203ab88aedb83ce15753a88bf54450d`. Command:
`pnpm --dir packages/shiitake load:live-updates`. Default workload; all six
LOAD_* overrides unset; three trials; both overflow tests included serially.
13/13 tests pass. Host maximum 9.1435546875; all 15 samples below 16.

| Trial | Watched streaming max (ms) | Streaming p99 (ms) | Watched/control |
| ----- | -------------------------: | -----------------: | --------------: |
| 1     |                  11.850950 |           2.675903 |    1.065243615× |
| 2     |                  10.723895 |           4.347071 |    1.052503894× |
| 3     |                  15.208034 |           3.724479 |    1.201513361× |

Median by slowdown: 11.850950 ms (<50), 2.675903 ms p99 (<20), 1.065243615×
(≤1.2). Harness SHA256:
`8a9e09e259e3808dd96e2d697a7367f170aade88d8b4b54718f03ee692515231`.

<details><summary>Every host-load sample (UTC)</summary>

```text
2026-12-03T09:44:58.805569+00:00 load1=3.197265625
2026-12-03T09:45:28.805687+00:00 load1=4.17822265625
2026-12-03T09:45:58.805825+00:00 load1=4.28466796875
2026-12-03T09:46:28.805962+00:00 load1=4.923828125
2026-12-03T09:46:58.806113+00:00 load1=6.87744140625
2026-12-03T09:47:28.806439+00:00 load1=5.76904296875
2026-12-03T09:47:58.806661+00:00 load1=4.30517578125
2026-12-03T09:48:28.806867+00:00 load1=4.49169921875
2026-12-03T09:48:58.807090+00:00 load1=4.99462890625
2026-12-03T09:49:28.807280+00:00 load1=7.013671875
2026-12-03T09:49:58.807465+00:00 load1=6.54638671875
2026-12-03T09:50:28.807648+00:00 load1=8.00244140625
2026-12-03T09:50:58.807847+00:00 load1=7.2509765625
2026-12-03T09:51:28.808050+00:00 load1=9.02392578125
2026-12-03T09:51:57.270609+00:00 load1=9.1435546875
```

</details>

The median-by-slowdown selection is unchanged. Trial 3's raw slowdown,
1.2015133607394801×, is slightly over 1.2×; it is recorded, not rounded down or
replaced. The selected median passes every assertion. Both forced-overflow
continuity tests pass, sibling replay reads are zero, S4 CPU ratio to linear is
0.839715713, and eight actual waits receive zero progress frames.

The runtime trees at the qualified combined head are identical to the separate
owner fix PR #1887 at `80aca8e6b703c5ff3a609ac1da78ffbd230e96cc`. The load
harness and config are unchanged since the failed maintained attempts. Full
current Shiitake units: 143 files / 964 tests passed. Mule's full 193-test suite
and final 11-test deadline fixture/static/docs checks are reused from the
unchanged Mule source at `3435c5113d5b6573e4cac5a19d2a93c4439d31c7`. The later
baseline/issue documentation commit does not change the qualified runtime or
harness. Final PR Gate results are recorded in the PRs.

## Superseded peak-weighted correction after first Opus review

The later merged-head run at `0c9b9dab3618ad6e3042e566b690ba196db8f1b1` also
used the rejected equal-sample p99: 13/13 tests, selected maximum 10.986722 ms,
p99 2.315455 ms, slowdown 1.090796984×; maximum host load 8.200683594. These
numbers superseded the earlier receipt in the PR body but do not qualify the
corrected measurement method.

A deterministic two-second replay contains 379 normal 5 ms intervals and three
35 ms intervals (a 30 ms stall about 1.5 times/s). No CPU stall is generated.
The old shared collector reports p99 0.001215 ms and the new regression test
fails the unchanged <20 ms bar. The elapsed-time-weighted collector reports 30
ms, rejecting the same sparse stalls even though maximum lag is below 50 ms. The
real harness takes the maximum of this weighted value and the native 10 ms p99,
preserving the base detector as well.

The coverage regression supplies a one-second native-monitor window with only
920 ms observed and a 5 ms closing interval. The old 90% check accepts it; the
new boundary bound rejects the missing interior time.

Two further synthetic regressions preserve the base guards: native p99 rises
from 1 ms to 12 ms while weighted control p99 is 15 ms; subtracting combined
maxima would incorrectly report -3 ms added lag instead of the native 11 ms. The
corrected helper rejects it. A zero native control p99 is rejected even when the
weighted reading is positive. Both tests were red before the fix. All seven
focused sampler/control-health tests pass after correction.

### Superseded peak-weighted qualification

Opus re-review rejected this peak-weighted method because its p99 collapsed into
maximum lag. These values are historical, not current acceptance.

Qualification PASS at `2d1c5cde214880e247fc1dc7fd3190a363e41068`. Command:
`pnpm --dir packages/shiitake load:live-updates`. Default workload; all six
LOAD_* overrides unset; three trials; serial overflow cases; 16/16 tests pass.
All 16 host samples below 16; maximum 9.90478515625.

| Trial | Max lag ms | Native 10 ms p99 | Time-weighted p99 | Guarded p99 |     Slowdown |
| ----- | ---------: | ---------------: | ----------------: | ----------: | -----------: |
| 1     |  15.518773 |         3.008895 |         15.518773 |   15.518773 | 1.119874077× |
| 2     |  11.649799 |         1.894783 |         11.649799 |   11.649799 | 1.185254964× |
| 3     |  12.367305 |         5.450111 |         12.367305 |   12.367305 | 1.304059373× |

Selected median by slowdown: 11.649799 ms maximum (<50), 11.649799 ms p99 (<20),
1.185254964× (≤1.2). Control p99 17.816141 ms; native added p99 0.557056 ms;
weighted added p99 -6.166342 ms (each ≤10). Watched RSS growth 24,379,392 bytes
(<100 MiB). Harness SHA256:
`fb6f7db3ad084b3e5a34ff882a86c25a782d7de11a7e8b8fe774ece9fa5526e6`. P99 is
always the larger of the native 10 ms and time-weighted readings. Native
coverage is independent of the manually closed interval list.

<details><summary>Every host-load sample (UTC)</summary>

```text
2026-12-03T12:02:19.539981+00:00 load1=8.19970703125
2026-12-03T12:02:49.540100+00:00 load1=8.95068359375
2026-12-03T12:03:19.540250+00:00 load1=7.841796875
2026-12-03T12:03:49.540398+00:00 load1=8.2275390625
2026-12-03T12:04:19.540570+00:00 load1=7.5732421875
2026-12-03T12:04:49.540739+00:00 load1=7.2041015625
2026-12-03T12:05:19.540888+00:00 load1=9.90478515625
2026-12-03T12:05:49.541028+00:00 load1=8.60986328125
2026-12-03T12:06:19.541206+00:00 load1=8.37841796875
2026-12-03T12:06:49.541374+00:00 load1=9.67822265625
2026-12-03T12:07:19.541557+00:00 load1=8.91796875
2026-12-03T12:07:49.541805+00:00 load1=8.3037109375
2026-12-03T12:08:19.541994+00:00 load1=8.056640625
2026-12-03T12:08:49.542182+00:00 load1=7.53076171875
2026-12-03T12:09:19.542377+00:00 load1=8.12255859375
2026-12-03T12:09:35.885942+00:00 load1=8.0029296875
```

</details>

The later result-recording commit changes only this baseline and the issue. The
corrected harness and runtime bytes remain identical to the qualified source
above; the final-head Gate is recorded in PR #1856.

## Uniform-delay correction after Opus re-review

The peak-weighted collector incorrectly reports 25 ms p99 for one 25 ms lag in a
two-second window. The new isolated-stall regression was red on that revision.
With delay spread uniformly over `(0, L]`, the tail equation is `25 - x = 20`,
giving p99 5 ms while maximum lag stays 25 ms.

The repeated sparse-stall replay remains two seconds with three 30 ms lags. Its
tail equation is `3 * (30 - x) = 20`, giving modeled p99 23.333333 ms, still
failing the unchanged <20 ms bar. A fresh mutation run confirms that the same
test is red on the original equal-count 5 ms collector (p99 0.001215 ms); the
exact fixed source was restored afterward. No CPU stalls were generated. All
eight focused sampler/control-health regressions pass. The native 10 ms floor,
independent relative guards and coverage checks are retained unchanged from the
review-1 correction.

### PR #1856 uniform-delay qualification (before relative-guard follow-up)

Qualification PASS at `2a35c83ee9286b7d8d32b158494fcd107986a503`. Command:
`pnpm --dir packages/shiitake load:live-updates`. Default workload; all six
LOAD_* overrides unset; three trials; serial overflow cases; 17/17 tests pass.
All 16 host samples below 16; maximum 10.68212890625.

| Trial | Max lag ms | Native 10 ms p99 | Uniform-delay p99 | Guarded p99 |     Slowdown |
| ----- | ---------: | ---------------: | ----------------: | ----------: | -----------: |
| 1     |  13.478266 |         2.058623 |          4.946546 |    4.946546 | 1.154764133× |
| 2     |  13.488162 |         2.107775 |          4.785831 |    4.785831 | 1.161202105× |
| 3     |  11.054224 |         2.214271 |          3.175867 |    3.175867 | 1.186390281× |

Selected median by slowdown: 13.488162 ms maximum (<50), 4.785831 ms p99 (<20),
1.161202105× (≤1.2). Control p99 9.786439 ms; native added p99 0.720896 ms;
modeled added p99 -5.000608 ms (each ≤10). Watched RSS growth 25,165,824 bytes
(<100 MiB). Harness SHA256:
`59a8335f3e708e0fe9116cfb32228d78e802547c215865390cb135c375fda43c`. P99 is
always the larger of the native 10 ms and uniform-delay readings. Native
coverage is independent of the manually closed interval list.

<details><summary>Every host-load sample (UTC)</summary>

```text
2026-12-03T17:21:44.265556+00:00 load1=3.3857421875
2026-12-03T17:22:14.265683+00:00 load1=3.68505859375
2026-12-03T17:22:44.265854+00:00 load1=3.04150390625
2026-12-03T17:23:14.266062+00:00 load1=2.97216796875
2026-12-03T17:23:44.266235+00:00 load1=3.71240234375
2026-12-03T17:24:14.266424+00:00 load1=3.29345703125
2026-12-03T17:24:44.266590+00:00 load1=2.81103515625
2026-12-03T17:25:14.266740+00:00 load1=2.7177734375
2026-12-03T17:25:44.266906+00:00 load1=3.49072265625
2026-12-03T17:26:14.267108+00:00 load1=5.5380859375
2026-12-03T17:26:44.267347+00:00 load1=10.68212890625
2026-12-03T17:27:14.267536+00:00 load1=7.93701171875
2026-12-03T17:27:44.267681+00:00 load1=5.83349609375
2026-12-03T17:28:14.267808+00:00 load1=4.4150390625
2026-12-03T17:28:44.267981+00:00 load1=3.3720703125
2026-12-03T17:28:45.583721+00:00 load1=3.3720703125
```

</details>

The later result-recording commit changes only this baseline and the issue. The
corrected harness and runtime bytes remain identical to the qualified source
above; the final-head Gate is recorded in PR #1856.

## Relative-guard follow-up after PR #1856

The modeled metric is named `streamingModeledP99Ms`, matching the uniform-delay
model. The relative overhead bar now uses only native 10 ms p99, as on base; the
absolute streaming p99 remains `max(native, modeled) <20 ms`. The extra modeled
relative bar made a single 35 ms lag in two seconds fail against a clean
control: its modeled p99 is `35 - 20 = 15 ms`, within the absolute budget but
over the extra 10 ms relative budget. No interval is dropped or retried. The
native relative limit remains 10 ms, and a noisy modeled control cannot hide a
native regression. Maximum lag remains <50 ms and slowdown remains ≤1.2×.

The 35 ms regression replays 392 ordinary 5 ms intervals and one 40 ms elapsed
interval, yielding 15 ms modeled p99 and 35 ms maximum lag. It must pass the
relative check when native p99 is unchanged. The existing sparse 30 ms-stall and
isolated 25 ms-lag regressions remain unchanged.

### Current follow-up qualification

Qualification PASS at `7608fc86dbe3bb8b988477dc5f4ba0769b9a1a47`. Command:
`pnpm --dir packages/shiitake load:live-updates`. Default workload; all six
LOAD_* overrides unset; three trials; serial overflow cases; 18/18 tests pass.
All 14 host samples below 16; maximum 4.60107421875.

| Trial | Max lag ms | Native 10 ms p99 | Uniform-delay p99 | Guarded p99 |     Slowdown |
| ----- | ---------: | ---------------: | ----------------: | ----------: | -----------: |
| 1     |  10.546648 |         2.984319 |          2.901662 |    2.984319 | 1.154538656× |
| 2     |  12.215689 |         3.230079 |          4.058033 |    4.058033 | 1.174399981× |
| 3     |  18.676153 |         1.886591 |         10.113570 |   10.113570 | 1.193554099× |

Selected median by slowdown: 12.215689 ms maximum (<50), 4.058033 ms p99 (<20),
1.174399981× (≤1.2). Native added p99 1.982464 ms (≤10). Modeled added p99
-1.051490 ms is diagnostic only; the modeled absolute p99 remains part of the
<20 ms bar. Watched RSS growth 24,641,536 bytes (<100 MiB). Harness SHA256:
`dbadd39acbeefa547d304a687b9df32a5463c35c2af2af0bb95953a3b550a4da`. P99 remains
the larger of native 10 ms and uniform-delay readings. Native coverage is
independent of the manually closed interval list.

<details><summary>Every host-load sample (UTC)</summary>

```text
2026-12-03T18:02:16.472497+00:00 load1=2.1337890625
2026-12-03T18:02:46.472638+00:00 load1=2.203125
2026-12-03T18:03:16.472823+00:00 load1=3.55419921875
2026-12-03T18:03:46.472963+00:00 load1=3.07275390625
2026-12-03T18:04:16.473089+00:00 load1=3.04296875
2026-12-03T18:04:46.473243+00:00 load1=2.36181640625
2026-12-03T18:05:16.473415+00:00 load1=2.5390625
2026-12-03T18:05:46.473588+00:00 load1=2.259765625
2026-12-03T18:06:16.473772+00:00 load1=2.9228515625
2026-12-03T18:06:46.473879+00:00 load1=2.53125
2026-12-03T18:07:16.474062+00:00 load1=4.189453125
2026-12-03T18:07:46.474225+00:00 load1=4.60107421875
2026-12-03T18:08:16.474371+00:00 load1=3.57958984375
2026-12-03T18:08:43.274283+00:00 load1=3.00439453125
```

</details>

The later result-recording commit changes only this baseline and the issue. The
harness and runtime bytes remain identical to the qualified source above; the
follow-up PR records its final-head Gate.
