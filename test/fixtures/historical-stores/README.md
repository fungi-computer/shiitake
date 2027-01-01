# Historical Agent stores

Historical Agent stores written by Fungi's own hosts. The marker 1–6 stores
below come from the last commit that used each marker; the capacity stores are
synthetic pre-release snapshots described separately. They exercise retained
Agents, Sessions and history, never data copied from a person's Computer.

| File                    | Marker | Written by commit                          |
| ----------------------- | ------ | ------------------------------------------ |
| `marker-1.agent.sqlite` | 1      | `1ea10e44f1b4b9fdeea88b9366c7d4a5b2451918` |
| `marker-2.agent.sqlite` | 2      | `961550ce677077f7d1d66ce66fba5ed723ca91a5` |
| `marker-3.agent.sqlite` | 3      | `1e7e73d94c3ee4191cc357227c60a46a8fe9ea3d` |
| `marker-4.agent.sqlite` | 4      | `20a27d9c67fc4d245a42b790845756990afd2fd7` |
| `marker-5.agent.sqlite` | 5      | `cbaff484459e1d5c1907d8e8042bf54fa583a5da` |
| `marker-6.agent.sqlite` | 6      | `12e3e02165cf9f31b219f2d6f0bff29b8b75fc1a` |

## Which markers shipped

The 266 npm tarballs examined for PR #963 contain markers 1, 3 and 6, not 2, 4
or 5. This is a bounded publication survey, not a claim about future releases.
The marker constant in `package/dist/internal/woodstock/session-store.js`:
`@fungi.computer/shiitake` 0.0.1, 0.1.0 and 0.2.0 write 1 (published 15 to 17
October 2026), 0.3.0 to 0.11.1 write 3 and 0.12.0 to 0.18.3 write 6.
`@fungi.computer/spore` 0.1.1 bundles 1 (17 October), 0.2.0 to 0.8.3 bundle 3
and 0.9.0 to 0.15.1 bundle 6. `@fungi.computer/truffle` 0.1.1 depends on
shiitake 0.2.0 (marker 1), 0.2.0 to 0.8.2 on 0.3.0 and later (marker 3), and
0.8.3 is the last that writes 3; 0.9.0 to 0.13.1 depend on marker-6 builds.
`@fungi.computer/oyster` 0.1.0 and 0.2.0 depend on shiitake 0.1.0 and 0.2.0
(marker 1), 0.3.0 to 0.13.1 on marker-3 builds, and 0.14.0 to 0.33.0 on marker-6
builds. The marker 2, 4 and 5 stores come from unpublished builds and are kept
because the upgrade must not depend on which builds were published.

The Spore evidence is its actual `package/dist/cli.js` bundle, following the
variable passed to
`INSERT INTO woodstock_schema (version, protocol) VALUES (?, ?)`: `dwn = 1` in
0.1.1, `pTn = 3` in 0.2.0 and `uRn = 6` in 0.9.0. Oyster and Truffle use the
exact Shiitake dependency in their tarball's `package/package.json`; that
dependency's tarball supplies `currentWoodstockSchemaVersion`. The survey
includes each package's `0.0.0-stage` placeholder and Oyster 0.0.1, where no
marker was found; absence is not assigned a guessed version. PR #963 records the
complete version list.

## Fixture contents and privacy

Nothing in the stores is anyone's own data. Each has an Agent named "Fixture
Agent", three Sessions of scripted prompts and replies from a stub model, `list`
and `read` tool calls over a note, an `execute` call that reads a one-pixel
image (so its result carries image details), two long prompts and a compaction
over them, and one loop timer. Markers 3 to 6 also hold one automatic retry.
They were never copied from a person's `.fungi` folder, and must not be: a real
store holds prompts, code and secrets.

## Regenerating

Check out the commit in a temporary `git worktree` under `.botanical/`, install
and build `@fungi.computer/truffle` there, copy
`runtimes/local/test/fixtures/historical-store.generator.mts` into the same path
of that checkout, and run it from `runtimes/local` with an empty scratch folder
outside any repository (a repository's own skills would otherwise enter the
stored prompts):

```sh
O=$(mktemp -d /tmp/botanical-test.XXXXXX); mkdir -p "$O/home"
HOME="$O/home" node --import tsx test/fixtures/historical-store.generator.mts "$O"
```

Markers 1 and 2 predate automatic retries in Local, so they are generated with
`FIXTURE_RETRY=0`. The generator prints the store's path; copy that one file. In
a current checkout the same script is
`pnpm --dir runtimes/local fixture:historical-store <folder>`.

## Reader-first capacity stores

EXISTING OWNERS IN THIS REPO: reuse Woodstock's versioned decoder/recovery and
Watchdog's durable jobs. `test/capacity-store-reader.test.ts` uses the ordinary
Cloudflare adapter on `createNativeSqliteOwnerFixture`, not a compatibility
reader. The producer is Part 2's existing
`test/fixtures/restart-capacity.fixture.ts`, at the local, unpublished writer
revision `64d03b4fc58ddaf64bab37fcf14d61aa5bfa6324`.

All four databases were captured from that clean revision. The synthetic
producer uses stub models, a temporary folder, its real outer-commit checkpoint,
and SIGKILL. Python's maintained SQLite `backup` copies committed bytes,
including WAL state; no record or job was hand-authored. The saved variants stop
after the non-admission fact and run-start refund commit but before parking. The
other variants stop at the committed park.

| File                                           | Producer mode           | Kill checkpoint         | SHA-256                                                            |
| ---------------------------------------------- | ----------------------- | ----------------------- | ------------------------------------------------------------------ |
| `marker-10-model-wait.agent.sqlite`            | `parked`                | `job-parked`            | `3b3c0c7dcd9cbd1c404348bd4dfc143418e239e0dc4c6a022d054b3dac317533` |
| `marker-10-model-wait-saved.agent.sqlite`      | `wait-saved`            | `model-wait-saved`      | `1325f8da827f59b82ea4ac7ccb82383cf1b6cc04a2134e4827d8dbb57279ce0b` |
| `marker-10-compaction-wait.agent.sqlite`       | `compaction-parked`     | `job-parked`            | `a0fa4820fc1639ef9fcaba846c0f43c5fff0034b4981b6fd013a27b6ada60f47` |
| `marker-10-compaction-wait-saved.agent.sqlite` | `compaction-wait-saved` | `compaction-wait-saved` | `c90478c5c5e7e672a3419e39501dd5b488e69ae8f0ff965e4233df732114ac89` |

Each snapshot has marker 10 and its own original accepted default-lane job, with
`wait_for_wake=1`, no supplier send or terminal for that waiting work, and no
restart/recovery charge for it. Compaction snapshots also retain the earlier,
completed setup commands. These are native engine outputs, not production
stores. Regeneration changes IDs, timestamps and checksums; retain the producer
revision and checkpoint rather than editing SQLite rows to fit a test.

### Executed previous-release proof

Reader implementation `1f87118451c29f545b6d887c01d82b1c245a9df4` was applied as
a three-package patch to literal release
`eee838d2259cafa7c291f7e5abb67c724246d8f2`, built in that isolated worktree,
then exercised by the same real-consumer tests. No current Integration runtime
source was borrowed. `04b25209b3` has byte-identical entire Mule, Shiitake and
Watchdog package trees; the executed checkout was `eee838d225`, not a claimed
second binary run.

The local release build passed 24 tasks. Compatibility/history/unknown-format
scope passed 50 tests, plus 2 Mule ready-resume tests. The consumer opens the
stores using fail-running startup, drives alarms, and compares original job
IDs/payloads/FIFO sequence/deadlines/counters and journal bytes. Saved-running
jobs become queued; no accepted work is failed or removed and no model
acquisition occurs. Incoming stores stay marker 10. Separate ordinary-work
coverage completes a prompt while keeping marker 8 and emitting no wait fact or
armed readiness bit.

A counterfactual on that release checkout disabled only the positive
non-admission replay exemption: both saved-before-park cases failed. Restoring
the exact reader source returned all 5 consumer tests to green. This proves more
than marker/JSON recognition.

Reproduce the backport in an isolated worktree prepared with the maintained
`tooling/repository/scripts/worktree-ready.sh` interface:

```sh
# In the reader checkout:
git diff --binary 43a1c962e15abbd567572e8a9d7c7c52cf4f6ecb 1f87118451c29f545b6d887c01d82b1c245a9df4 \
  -- packages/mule packages/shiitake packages/watchdog > /tmp/reader.patch
# In the isolated eee838d225 release worktree, with its own installed dependencies:
git apply --3way --index /tmp/reader.patch
HEAVY_CLASS=build ~/bin/heavy pnpm turbo:run run build \
  --filter=@fungi.computer/mule --filter=@fungi.computer/watchdog \
  --filter=@fungi.computer/shiitake --concurrency=3 --output-logs=errors-only
HEAVY_CLASS=other ~/bin/heavy pnpm --dir packages/shiitake exec vitest run \
  test/capacity-store-reader.test.ts test/historical-store-upgrade.test.ts \
  test/compaction-entry-shape.test.ts
HEAVY_CLASS=other ~/bin/heavy pnpm --dir packages/mule exec vitest run \
  test/model-wait-reader.test.ts
```

This is Agent-store compatibility evidence, not a full Hub rollback or a
production rollout receipt. Hub migration numbering stays on the Integration
lane; it is not borrowed into this three-package release proof. The reader does
not produce waits or release them. Part 2 remains retained-data, rollback-unsafe
writer work and needs its own review and rollout decision.
