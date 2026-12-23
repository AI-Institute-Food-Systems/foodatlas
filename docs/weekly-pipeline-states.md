# Weekly pipeline — run states

Implemented by [`run_weekly.sh`](../infra/local/scripts/run_weekly.sh) and `infra/local/scripts/lib/`
(December 2026).

The weekly FoodAtlas update records its progress in one file, so a run that dies — host reboot, GPU
timeout, failed upload — is picked up by the next daily run instead of starting over or blocking
every run after it. Without this, three Fridays in a row (Dec 4, 11, 18 2026) published nothing.

## The state file

`infra/local/scripts/.weekly-state` — plain `KEY=value` lines. It holds the current week only.

```bash
RUN_DATE=2026_12_18
VERSION=v4.18
STATE=S3_SYNCED
GEMMA_JOB=2391
S3_VERSION=20261218T153012Z
FAILURES=0
```

| Key | Meaning |
| --- | --- |
| `RUN_DATE` | Date the week was opened (UTC, `YYYY_MM_DD`). Names every output folder for the week. Never changes on retries. |
| `VERSION` | Release number reserved for the week (`vX.Y`). Carried over to the next week if never published. |
| `STATE` | The last step that **finished** — one of the codes below. |
| `GEMMA_JOB` | SLURM job ID of the week's Gemma job. Required at `GEMMA_QUEUED`. |
| `S3_VERSION` | Timestamp of the week's upload under `s3://<kgc-bucket>/outputs/`. Required at `S3_SYNCED` and `RDS_LOADED`. |
| `FAILURES` | Runs in a row that ended in an error without advancing `STATE` — including runs killed by a signal or killed outright. Reset to 0 whenever `STATE` advances. |

- Only the pipeline writes the file, always atomically (temp file next to it, then `mv`). The driver
  parses it line by line and never `source`s it; an invalid file is left untouched, alerted on, and
  blocks the pipeline until a human fixes it.
- **A failure is not a state.** A failed run leaves `STATE` where it was and adds 1 to `FAILURES`;
  the next run retries the same step.
- While a run works on a week it keeps `.weekly-state.attempt` next to the state file. A run that
  finds one left over knows the previous run was killed without cleanup (power loss, `kill -9`, the
  out-of-memory killer) and counts it as a failure.

## States

```
STARTED → IE_DONE → GEMMA_QUEUED → GEMMA_DONE → KGC_DONE → NOTES_DONE → S3_SYNCED → RDS_LOADED → PUBLISHED
             │                                                  │
             └── no new sentences ──────► NO_RELEASE ◄──────────┴── graph unchanged
```

`PUBLISHED` and `NO_RELEASE` end the week. Before continuing, a run checks the current state's
evidence. If it is missing before `S3_SYNCED`, `STATE` moves back and the step runs again (not
counted as a failure); from `S3_SYNCED` on, the run stops and alerts — production was changed
outside this run.

| Code | What is true | Evidence | Next run does |
| --- | --- | --- | --- |
| `STARTED` | Week opened; `RUN_DATE` and `VERSION` fixed. | — | IE search → retrieval → filtering (stages 2–3 only if the search already finished). Refuses and alerts if the week's extraction already finished; moves leftover chunks of an older input and other weeks' search staging folders into `_stale/`. |
| `IE_DONE` | This week's sentences to extract are ready. | `backend/ie/outputs/filtering/<RUN_DATE>/filtered_sentences/information_extraction_input.tsv` | Extraction `.json` already there → `GEMMA_DONE`. A Gemma job for the week already in SLURM → attach to it. No sentences → empty marker, `NO_RELEASE`. Otherwise submit the Gemma job → `GEMMA_QUEUED`. |
| `GEMMA_QUEUED` | Gemma job is in SLURM: waiting for GPUs or running. | (own rule) | Job listed → wait for it, up to 20 h per run; then exit (counted) and re-attach next run. Job gone with `extraction_predicted.json` → `GEMMA_DONE`. Job gone without it → resubmit once (finished chunks are skipped). |
| `GEMMA_DONE` | This week's extractions are final. | `backend/ie/outputs/extraction/<RUN_DATE>/extraction_predicted.json` | Run KGC. |
| `KGC_DONE` | Graph rebuilt from every week's extractions; `outputs/kg/newsletter.json` written. | extraction `.json` | Render the newsletter and `SUMMARY-<VERSION>.md`. |
| `NOTES_DONE` | Newsletter and release summary written for `VERSION`. | `backend/kgc/release_notes/SUMMARY-<VERSION>.md`, extraction `.json` | First check whether the upload already happened (a `PreviousFAKG` snapshot newer than the summary that matches the build, or that S3 `LATEST` names) → `S3_SYNCED`. Otherwise the release report: unchanged → delete the summary, `NO_RELEASE`; changed → upload to S3. |
| `S3_SYNCED` | Build uploaded; S3 `outputs/LATEST` = `S3_VERSION`; release baseline snapshot taken (`backend/kgc/data/PreviousFAKG/<S3_VERSION>`). **The website still serves the old data.** | S3 `outputs/LATEST` equals `S3_VERSION` | `run-data-load.sh <S3_VERSION>` → `RDS_LOADED`. **Never rebuild from here** (see Manual operations). |
| `RDS_LOADED` | Production database loaded; the website serves the new data. | — | `publish-bundle.sh <VERSION> … --kgc-run <S3_VERSION>` → `PUBLISHED`. |
| `PUBLISHED` | Public bundle and `bundles/index.json` uploaded. **Week done.** | — | Nothing until the next week opens. |
| `NO_RELEASE` | Nothing new this week: no new sentences, or graph identical to the last release. **Week done.** | — | Nothing until the next week opens. `VERSION` carries over. |

## The daily run

Cron runs `run_weekly.sh --build-and-publish --no-prompt` once a day. A new week opens at the first
run on or after each Friday (UTC). Each run:

1. Takes the lock. If another run holds it, exits 0 — and alerts if that run's week logs haven't
   changed for 30 h (stalled).
2. Loads the state, then checks for an upload that happened but was never recorded (see
   `NOTES_DONE`).
3. If a new week is due (or there is no state file), decides what happens to the current week:
   - `PUBLISHED` / `NO_RELEASE` → open the new week: `STATE=STARTED`, `RUN_DATE` = today.
   - Its extraction already finished → keep it: finish it first (no GPU needed), then open the new
     week in the same run.
   - Its Gemma job is still in the SLURM queue (pending or running, recorded or not) → keep it:
     finish the week; the new week opens on a later run. Cancelling would put the replacement job
     at the back of a busy queue every Friday.
   - Otherwise stopped **before** `S3_SYNCED` → abandon it (alerted): keep all its folders, open the
     new week with the same `VERSION`. The new week picks up the old week's articles on its own: the
     pending ledger hands them to the next run, and KGC reads every week's extractions.
   - At `S3_SYNCED` or `RDS_LOADED` → finish publishing it first, then open the new week.
4. If `STATE` is `PUBLISHED` or `NO_RELEASE`, exits 0.
5. Otherwise continues from `STATE`, writing the next code after each step.

**Version rule:** a week opened after `PUBLISHED` gets the higher of (highest
`release_notes/SUMMARY-vX.Y.md` + 1) and (the published `VERSION` + 1), so a published number is
never handed out twice. After `NO_RELEASE` or an abandon, `VERSION` carries over.

**Alerts** go to `infra/local/scripts/logs/weekly/ALERTS.log` and to `WEEKLY_ALERT_CMD` when set. In
production that is `alert_github_issue.sh`, which files an issue in the private repo named by
`WEEKLY_ALERT_REPO` (or comments on the open one); both are set in the repo-root `.env`. The pipeline alerts when `FAILURES` reaches 2, and at once
when: S3 `LATEST` changed outside the pipeline, the state file is invalid, a run is stalled, a week
is abandoned, or a finished week's input would be rebuilt.

## Modes

| Flag | Does |
| --- | --- |
| `--build-and-publish` | Runs the week through `PUBLISHED` (the cron mode). |
| (none) | Builds up to `NOTES_DONE` and stops; the week stays open. |
| `--ie-only` | Stops after `GEMMA_DONE`. |
| `--publish` | Continues publishing the current week from `NOTES_DONE`, `S3_SYNCED` or `RDS_LOADED`; never builds. Publishes even if the graph is unchanged. |
| `--dry-run` | At `NOTES_DONE` only: previews the publish; never changes the state file or production. |
| `--date`, `--version` | Only when the run opens a new week. `--version` must be above every published version. |
| `--no-prompt` | Skips the confirmations. Without it, a run asks before IE and before its first production change for each week; "n" stops cleanly, no answer counts as a failure. |

## Lock

`infra/local/scripts/.pipeline-weekly.lock`, held with `flock -n`. The kernel releases it when the
holding process dies for any reason (crash, kill, reboot), so it never goes stale and never needs
deleting by hand. It is a separate file from the state file because the atomic `mv` replaces the
state file, which would drop a lock held on it.

## Manual operations

- **Where is this week?** `cat infra/local/scripts/.weekly-state`
- **Is a run active?** `flock -n infra/local/scripts/.pipeline-weekly.lock true && echo idle`.
  Edit the state file only when idle.
- **Skip this week:** set `STATE=NO_RELEASE`.
- **Redo a step:** set `STATE` to the code before it — only for steps before `S3_SYNCED`. To redo IE
  for a week whose extraction finished, first move `backend/ie/outputs/extraction/<RUN_DATE>` aside;
  the pipeline refuses to rebuild a finished week's input.
  **Never move `STATE` back from `S3_SYNCED` or later:** S3 `LATEST` and the release baseline
  already point at this build, so a rebuild compares against itself, ends as `NO_RELEASE`, and the
  website never gets the data.
- **Publishing by hand** (`--publish`, `--build-and-publish`) uses the same lock and state file, so
  a hand publish marks the week `PUBLISHED` and the daily runs stop for that week.

## Invariants the design relies on

- **The Gemma job writes `extraction_predicted.json` itself, last and atomically.** SLURM accounting
  is disabled on `taglab`, so nothing can ask SLURM afterwards how a job ended; that file is the only
  proof it succeeded.
- **`extraction_predicted.json` is the only "week extracted" marker** — for the pending ledger, for
  filtering's already-extracted papers, and for KGC. A half-finished job leaves a partial `.tsv`,
  which must never count.
- **The Gemma job is submitted straight to SLURM**, and the GPU free-memory check runs inside the
  job, while it holds the GPUs. Checking before submitting lets other queued jobs take the GPUs
  first.
- **SLURM is queried by user and job name** (`squeue --me`), never `squeue -j`: a finished job's
  record is purged after 5 minutes, and `squeue -j` then fails.
- **`VERSION` is read from the state file**, never recomputed from `release_notes/` after `STARTED`.
