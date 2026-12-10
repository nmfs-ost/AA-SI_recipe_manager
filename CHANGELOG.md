# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed: a Dask run's memory grew with every task of a large fan-out

- The run context went to the workers inside every task message. It carries
  each step's fingerprint payload, which for a folder input lists every file
  in the folder, and Dask keeps its recent messages. On the RL2604 raw file
  scan (18,587 files, a folder of 40,617 entries) that kept two copies of the
  listing per file scanned: 7 GB after 156 files with four thread workers. The
  context is now sent to a client's workers once and each task message refers
  to it. The same scan stayed at 0.57 GB over 1,493 files.
- A task still works on its own copy of the context object, so no two tasks
  share a checkpoint store. Results and step hashes are unchanged.

### Changed: small saved results come back with their task

- When a step outside a mapped chain reads a checkpointed member, the client
  read every instance back from the cache when the chain finished, one at a
  time: about a quarter second each against a bucket, 26 minutes for the 5,763
  raw file scans of RL2307. A result that is all JSON and under 64 KiB now
  comes back with the task that computed it. For a cache hit the worker reads
  it, so the reads run on every worker at once. The value goes through JSON
  first and equals what a reload gives.
- Datasets and other saved data are reloaded lazily by the client as before.
  No step hash moves and nothing about the cache changes.
- `TieredCheckpointStore.load_json` and `CheckpointManager.load_json` load an
  instance whose outputs are all saved as JSON, and give None otherwise.

### Added: `convert_float_precision` op

- Converts the per-sample variables of an Sv dataset (Sv, echo_range, depth) to
  32-bit floats. Placed before the checkpointed Sv step of a survey recipe, it
  cuts the saved Sv to less than half: 166 MiB against 359 on a full HB2407
  file. No existing recipe uses it, so no step hash moves.

### Changed: faster windowed runs over a bucket cache

- A file's saved Sv on a bucket is downloaded once per file, where each
  compute on it read it again. Chunks stay in memory, compressed, up to 512 MiB
  per saved result, until the file's steps finish. It uses zarr's experimental
  cache store, and turns itself off if the installed zarr lacks it or has
  changed it. A two hour HB1603 window, six files, ran in 3 minutes where it
  took 11 sequentially, and in 2.4 where it took 10 with four Dask workers.
- Under Dask and Prefect, a file with nothing to compute or load (outside the
  window, by the span index or the empty index) runs in the main process
  instead of being sent to a worker.
- A step's `execution` hints count only when the step runs. HB1603's
  `read_raw` asks for worker processes, and used to force them on every run of
  the per-file chain, even when it was skipped; the run's own scheduler setting
  now applies.
- No step hash moves.

### Changed: empty files of a windowed run cost one index file, not an entry each

- A time window over a survey leaves most files empty. Each used to be saved
  as its own cache entry for every saved per-file step: about 13,000 small
  files for a two hour window over the 3,322 files of HB1603. Their instance
  hashes are now listed in one file per step, under `_empty_index/` in the
  cache folder. Skipping the files outside a window takes seconds, where it
  took over three minutes on a laptop.
- Previews, `--only` runs, reruns and `aa-recipe artifacts` treat a recorded
  file as cached, as they treated its entry. `artifacts` reports how many
  are empty. Entries of nulls saved before are still read.
- The client says so when every file of a step is empty.
- `clean --all` removes the index; the default `clean` removes it for the
  steps it clears.
- The cache entry of each file no longer repeats the run's whole raw file
  list: about 2 KB against 280 KB on HB1603. The list stays on the entries
  of steps that are not per file, and in the provenance record.
- No step hash moves.

### Fixed: a windowed run still read the cache for every file the span index skipped

- When the span index showed a file outside the window, the window step was
  skipped, but a later step of the chain that also reads another saved step
  (HB1603's `dive_depth` takes the survey's transducer depth) still had that
  checkpoint probed and opened for every skipped file: about one second per
  file against a bucket, 3,316 times for a two hour HB1603 window. A step
  that reads an empty step as its data is now known to be empty before the
  file runs, so nothing it reads is fetched. No step hash moves.

### Fixed: a resumed run on a bucket cache failed after its last file

- A run that resumed a partly finished per-file chain with Dask process workers
  listed the step's cache folder at the start, and fsspec kept that listing for
  the life of the process. Entries the workers saved later were then reported
  missing, so the run stopped with "no checkpoint for step ..." once every file
  was done (HB2407, 1554 files, 4.7 hours in). The finished files were saved
  and a rerun picked them up. `StorageLocation.listdir` now reads a remote
  folder fresh and does not keep the listing.

### Added: a failed run says why in its manifest and log

- `manifest.json` of a failed run has an `error` entry with the exception's
  type and message and the step that raised it, if one did.
  `standard_out.txt` ends with the error and its traceback, including an error
  raised between steps, which used to leave nothing there.

### Fixed: a Dask process worker computes its own task's arrays

- Inside a task on a local process worker, a dask compute (any lazy array an
  op reads) went to that worker's own cluster: one file's arrays were spread
  over every worker process and copied between them. On the HB2407 survey run
  this made each file about three times slower and stacked several files'
  arrays on one worker until Dask killed it (KilledWorker), with "Sending large
  graph of size 44 MiB" warnings. Such a compute now runs on a thread pool in
  the process running the task.
- That pool is the worker's share of the machine's cores, rounded up (two
  threads for ten workers on sixteen cores), so a run with many workers does
  not start a full-size pool in every process. It reaches the worker through
  the `AA_RECIPE_TASK_THREADS` environment variable.
- A task on an external cluster's worker computes locally too, on a pool of
  that machine's full core count. Thread workers, which run in the caller's
  process, are not affected. Results and step hashes are unchanged.

### Fixed: the client server with FastAPI 0.165 and opentelemetry-api 1.46

- The `server` and `dev` extras cap `opentelemetry-api` below 1.46. FastAPI
  0.150 and later depend on it, and FastAPI 0.165's telemetry calls the
  `get_logger` signature that 1.46 dropped, so with both every request failed
  with a `TypeError`. A fresh install resolves both to their newest versions.

### Added: `omit_unset` on `extract_standardized_cal_params`

- The op spec gains the optional `omit_unset` param of the calibration
  function behind it. Set true, calibration parameters with no value on any
  channel are left out, so `compute_sv` uses the raw file's own values and
  `ep_add_splitbeam_angle` works on EK80 data whose calibration files report
  no angle sensitivity. Unset, nothing changes and no step hash moves.

### Added: Export, a server folder browser and save to this computer in the client

- File > Export writes the session's recipe as a notebook, a Python script
  or an echodataflow flow, to a folder on the server or to this computer.
  The server side is `POST /api/sessions/{sid}/export` (with a dry run that
  lists the files) and `POST /api/sessions/{sid}/export/content`.
- `GET /api/folders` lists the folders under the server's recipe roots, and
  the client's folder browser uses it for Export and Save As. Paths outside
  the roots are refused.
- The client passes its `spec_dirs` with every request that loads a recipe.
- The diagram has a minimap toggle beside fit. Popped out panes copy the
  page's stylesheets inline, so they keep their styles across a rebuild.
- `aa-recipe generate` reads the run config as `run` does: its inputs, with
  `--input` values on top, are the values the output starts from. It gains
  `--config`, `--base-dir` and `--dry-run`. An existing echodataflow sidecar
  blocks the write unless `--overwrite` is given.

### Fixed: the span index never describes a replaced checkpoint

- Every save of a mapped instance now records its time span in the write
  tier's span index, or clears the span recorded before when the new result
  has none. `--no-span-index` only stops the skipping; saves are recorded
  either way.
- A forced run removes, from the write tier's span index, the entries of the
  instances it is about to replace, before replacing any of them. Entries of
  the step's other instances, such as survey files outside the run's query,
  are kept. When the index cannot be changed the run stops there, before
  anything is replaced. A later failed index write then leaves no entry, so
  the next run opens the data.
- A span is used only from the tier whose listing holds the instance's
  checkpoint, so a user checkpoint never takes a span the survey tier recorded
  for its own. A user run records the spans of cache hits only when the hit
  is in its write tier.

### Fixed: a default folder the earlier hash rule never listed is not adopted

- A step that reads a fingerprinted folder input left at its default no
  longer uses an entry saved under the earlier hash rule, which hashed the
  folder by name only. It computes once, with the steps after it. A step
  whose op param fingerprints the same folder the same way, such as
  `initial_setup` and `standardize_calibration_files`, still uses its
  earlier entry.
- An alias such a step was given before this fix stays readable at the
  current hash. Among the example and calibration recipes only
  `gen_cal_mapping` in `HB2407/calibration_pipeline.yaml` is affected, and
  only when it runs without its run config. For each such step, on each cache
  the recipe has run against since 2026-11-30, rerun with `--force-step` for
  that step and every step after it.

### Fixed: cache entries and runs

- A checkpointed step the span index finds empty is no longer saved on every
  run. Its save is skipped when the cache listing shows its entry and that
  entry's sidecar records every output as None; an entry that holds values
  is still replaced.
- When the alias of an adopted earlier entry cannot be written, because an
  artifact of the entry is gone, the step goes back to its current hash, so
  the run computes it and saves it there.
- `clean --all` removes entry folders that hold only `aliased.json`.
  `clean --stale` removes such a folder of one of the recipe's steps once no
  kept alias points at it. `clean --stale` protects an aliased earlier entry
  only within one cache root: an alias in the user root does not keep the
  survey root entry it points at.
- `result.migrated` and the manifest's `migrated` list the aliases a run
  wrote even when the run fails.
- A recipe whose outputs are all JSON values runs, saves its checkpoints and
  hits them without importing xarray or pandas.

### Fixed: run configs and paths in the client server

- A run config that is not valid YAML is reported as a run config problem
  ("Config file ... is not valid YAML"). It used to make every request of an
  open session fail with a 500, and the CLI commands stop with a traceback.
- A session notices an `aa-recipe.config.yaml` created in the recipe's folder
  after it opened, and a home config, as it already noticed the recipe's own
  `<stem>.config.yaml`.
- Applying inputs while a float input's unsaved default is NaN or infinity no
  longer fails: the value the client echoes back is taken as unchanged.
- A `gs://` or other remote URL given as an Export, Save As or run config path
  is refused with a 400 naming it. It used to be joined onto the recipe folder
  as a relative path.

### Fixed: generated notebooks, scripts and flows run as written

- NaN and infinity are written as `float('nan')`, `float('inf')` and
  `float('-inf')`, and a date value adds `import datetime`, wherever the
  generated code holds a value. Echodataflow sidecars write `.nan`, `.inf` and
  `-.inf`, so YAML reads them back as floats. Finite values are written as
  before.
- `${inputs.x}` inside a dict param, or a dict inside a list, is written as the
  input's variable, so editing the inputs cell changes it there too. The
  HB1603 demo's `windows=` now follows `analysis_start` and `analysis_end`.
- In a notebook or script, a mapped member whose input from an earlier member
  is None for an item is skipped for that item and its outputs are None, as
  the executor does. The docs site's Python tab is unchanged.

### Fixed: the client

- With one recipe root that could not be opened (missing, a file, or
  unreadable), Browse in the Export dialog entered the root, walked up out
  of the roots, came back to the roots and entered it again, sending
  requests without end. A root that would not open is now not entered
  again by itself: the roots are listed with the server's error above
  them, and the root can still be opened by hand.
- A session document without `inputs.unsaved` and `inputs.kept`, as a
  server started before the page was built sends it, left the page blank.
  The client now reads both lists through `unsavedInputs` and `keptInputs`
  in `web/src/api/models.ts`, which give an empty list when one is missing.
- The "server is older than this page, restart aa-recipe serve" message
  also shows for a 405 `method_not_allowed`, which is what an older server
  answers for a POST route it lacks.
- While an Export is writing, the format, tracker, destination, path and
  Browse controls are off, and they come back when it settles. Changing
  one of them reset the request, so the files were written but the dialog
  stayed open and no notice was shown.
- Ticking "Include the tracker" previews the server export again, so the
  files listed are those of the request Export sends.
- The download used where the browser has no save window adds its link to
  the document for the click and releases the file's URL a minute later.
  A URL released at once can fail the download in some browsers.
- The minimap button keeps one accessible name, "Minimap", with
  `aria-pressed` for its state, as Highlight connected does. Its tooltip
  still says Show or Hide.
- The Save dialog and the tooltip of the session badge name the third
  reason Save leaves a value in the session: the session does not edit
  the file that declares the input.

### Changed: `ep_add_splitbeam_angle` names a missing angle parameter

- The op now calls `aa_si_utils.utils.add_splitbeam_angle`, which checks the
  four angle calibration parameters in `ds_Sv` before calling echopype's
  `add_splitbeam_angle`. A parameter that is None on some channel, as a
  calibration that sets it on some channels only leaves it, stops the step
  with an error naming the parameter and the channel, where echopype failed
  with a `TypeError` dividing by None. The angles are unchanged, and
  the step hash does not move (`cache_key`, `param_map` and `output_map` are
  the same).

### Changed: a step's hash follows the input values it uses

- A recipe input now counts by the value a step uses, whether it came from the
  recipe's default, a run config, `--input` or the client. Before, only values
  a run passed were recorded, so the same value hashed differently as a default
  and as `--input`. Recipes run with their defaults keep every hash; a step that
  reads an input a run passed, or a fingerprinted path input left at its
  default, gets a new hash.
- A run now also passes a declared default to a step's wiring
  (`inputs: {x: ${inputs.name}}`); before, an optional port was left out and a
  required one failed.
- Entries saved under the earlier rule are still read. `compute_step_fingerprints`
  also returns `legacy_hashes`, and a step with nothing at its new hash uses an
  entry at its earlier hash, in every tier, in runs, previews, `step_artifacts`
  and `explain-cache`. `StepHash.legacy_hash` reports the earlier hash.
- A run that uses such an entry records it under the current hash too: an
  alias sidecar (`meta.json` with `earlier_hash`) in the run's write tier whose
  outputs point at the earlier entry's artifacts, for plain steps, markers and
  every instance of a fanned out step the run finds that way. From then on the
  entry is found at the current hash, so a value moved from `--input` or a
  session into the recipe's default still hits. Previews, `step_artifacts` and
  `explain-cache` write nothing. The run log and `manifest.json` list the steps
  served this way (`earlier_rule`) and the steps recorded (`migrated`).
  `clean --stale` keeps an earlier entry a kept alias points at; once the
  earlier entry is gone the alias is a miss. A `--force` run writes fresh
  entries under the current hash.
- A step whose wiring reads an input left at its default has no earlier entry
  to use and computes once, with the steps after it. A step that reads a
  fingerprinted folder input left at its default uses its earlier entry once
  and is tracked from the first run after this change: that run records the
  entry under the current hash, which holds the folder's listing, so a later
  change to the folder computes the step again.

### Changed: the client saves input values set in a session

- An input value set in a client session is an unsaved change. Save writes it
  as the default in the file that declares the input, Save As writes it into
  the copy, and Revert drops it. A value of an input the run config file also
  sets stays in the session through a Save, and Revert drops it too. A value
  equal to the file's default is not unsaved, and Save drops it. The session
  document lists them as `inputs.unsaved` and `inputs.kept`.

### Added: smooth_sv op and a pad on select_ping_time_range

- `smooth_sv` smooths Sv with a centered moving average over pings and range
  samples, taken in the linear domain. It runs after the fan-in, on Sv merged
  across files, so the window slides across file boundaries. NaN samples stay
  NaN unless `fill_missing` is set. Optional `start`, `end` or `window` trim
  the result after smoothing, and the step warns when fewer pings lie outside
  that window than the box needs. The average never crosses a gap longer
  than `max_gap` or a change in range spacing read from `echo_range`, such as
  a pulse length change; the pings on either side are smoothed separately.
  `check_range_spacing: false` turns the spacing check off for data known to
  share one range geometry.
- `select_ping_time_range` takes `pad`, a duration added to both ends of every
  window after any snapping, and the span index precheck applies it too. A
  padded selection feeding `smooth_sv` gives each ping of the true window the
  value it would have in a whole survey run. The param is declared without a
  `param_map` entry, so no step hash changes.

### Added: warnings output on the calibration ops

- `standardize_calibration_files` and `build_calibration_mapping` declare a
  `warnings` output, a list of dicts (`code`, `severity`, `calibration_key`,
  `band_hz`, `value`, `message`) the calibration library returns: a sphere
  that is large for a channel's frequencies and gaps in an FM channel at the
  standardize step; an average of different spheres, a large difference
  between combined calibrations and a hole left by a merge at the mapping
  step. The port is declared without an `output_map` entry, so no step hash
  changes and cached runs stay valid.
- `calibration_choices` may now average calibrations made with different
  spheres; the spec and the calibration docs say so.

### Added: warn_if_set on recipe inputs

- An input declaration may carry `warn_if_set: "<message>"`. Whenever the
  input resolves to a value, from the recipe default, the run config or
  `--input`, building the DAG warns with the input's name, its value and the
  message. Meant for optional inputs that are normally left unset, such as
  the debugging time window on the RL2307 calibration recipes. Not part of
  any step hash.

### Added: api.step_hashes and api.fingerprint_differences

- `api.step_hashes(recipe, inputs=..., storage_options=...)`: every step's
  cache identity under the recipe's current parameters, computed without
  running anything. Each `StepHash` carries the `step_hash` that addresses
  the step's entry, whether the step is `fanned_out` (mapped or swept, so
  its instances are stored under derived hashes), and the fingerprint
  `payload` those instances record as `fingerprint_payload`. Lets a tool
  outside the package, such as the EchogramGL viewer, find the checkpoint a
  recipe names.
- `api.fingerprint_differences(stored, current)`: the field by field
  payload comparison `explain-cache` reports for a miss.

### Added: phase_detect_seafloor op

- `phase_detect_seafloor`: seafloor detection with the phase-aware
  dynamic-programming picker in `aa_si_utils.seabed`. Drop-in swap with
  `detect_seafloor`, `ep_detect_seafloor`, `read_seafloor_line` and
  `hdbscan_detect_seafloor`: same `seafloor_depth` output port and shape,
  so `create_seafloor_mask` is unchanged. Reads split-beam angles off
  `ds_Sv` when `ep_add_splitbeam_angle` ran upstream and runs amplitude-only
  with a warning otherwise; takes an optional `z_prior` line to bound the
  search window. Returns the seabed echo's leading edge, so the dead-zone
  offset belongs in `seafloor_buffer_m`. Pings with no candidate are bridged
  and interpolated up to `max_gap_s`; longer gaps stay NaN and are masked
  entirely, as with `read_seafloor_line`. Backed by
  `aa_si_utils.seabed.detect_seafloor_phase`.
  Spec `version` 2 adds `min_seabed_sv_db` and skips pings with an empty
  search window instead of failing; the bump invalidates lines cached by
  version 1, which could sit on a scattering layer where the seabed was out
  of range.
  `mode: 2` adds the local shape features for surveys where a school sits
  on the bottom. With no `r_min` / `r_max` / `z_prior` the op runs the Mode
  0 slab estimator first and uses it as the search window, so a recipe needs
  no .bot or .evl input to mask the seabed. `examples/HB1603/sub_recipes/processing_lvl_2_phase.yaml`
  shows the swap with `ep_add_splitbeam_angle` enabled, and
  `examples/HB1603/processing_levels_pipeline_phase.yaml` runs the whole
  HB1603 pipeline with it.

### Added: the calibration pipeline as four separately cached steps

`generate_standardized_cal_mapping` did four jobs in one step, so it was one
cache entry: a crash part way through the raw scan lost the whole scan, and a
corrected manufacturer calibration file invalidated the scan along with the
parse. Four new ops split it. `read_raw_file_config` takes one raw file and
returns its channel configuration, meant to be mapped over the raw file list;
`record_raw_file_configs` is the fan-in and writes `raw_file_configs.yaml`;
then `standardize_calibration_files` and `build_calibration_mapping`.

The fused op stays registered and behaves as before, as a thin sequence over
the same functions, so existing recipes are untouched.

Measured on the 57-file HB2407 example: killed 45 seconds into a cold scan, 19
of 58 per-file instances survived and the resume scanned the other 39. Changing
a manufacturer calibration file re-runs the parse and the mapping and leaves the
scan cached, since `cal_input_folder` is fingerprinted separately. Deleting
`raw_file_configs.yaml` rebuilds it from the cached scans without re-reading a
raw file. Adding a raw file still re-scans every file, because `initial_setup`
fingerprints the raw folder and every instance descends from it.

`example_recipes/HB2407/calibration_pipeline_staged.yaml` demonstrates the
staged form, and `sub_recipes/processing_lvl_1_per_file.yaml` now uses it.

### Added: steps can prompt on the real terminal

A step's stdout goes to the run log, so `input()` inside one printed its
question where nobody could see it and the run appeared to hang.
`executor/console.py` writes to the stream the log router wrapped, and raises
`NoConsoleError` when there is no interactive input rather than blocking.
Outside a step it defers to the builtin `input()`, so notebooks are unaffected.
This makes `conflict_resolution: "interactive"` usable on the calibration
mapping step.

### Fixed: calibration outputs are recorded as artifacts

The calibration steps never reported the files they wrote, and
`_artifacts_present` treats an empty recorded list on a non-sink step as
"present", so a cached step never rewrote deleted files.
`calibration_pipeline.yaml` worked around this with `regenerate: always`. The
staged steps record their outputs, so `regenerate: if-missing` works.
`standardize_calibration_files` records its output directory rather than the
individual channel files, which lets a wiped folder rebuild without undoing the
deliberate single-file deletion the conflict workflow depends on.

### Added: an experimental spec folder, and a git pin now outranks a pypi range

Specs under `src/aa_recipe_manager/registry/builtin/specs/experimental/` load
into the registry like any other, so recipes use them unchanged, but they are
held to a different promise: they may pin a package to an unreleased build. The
`all-builtin-specs` extra deliberately does not cover them, since one
environment holds one build of a package and rolling those pins in would push
every user onto unreleased code for ops most will never call. A recipe using an
experimental op needs its own environment from `aa-recipe env create`.
`hdbscan_detect_seafloor` moves there, and `ep_resample_to_geometry` is added
there.

Making that work needed a resolver fix. `_merge_dependency` de-duplicates by
package name and kept whichever source it saw first, so a recipe where
`compute_sv` wanted `echopype` from PyPI and a later step pinned it to a commit
resolved to PyPI, dropped the pin, and set a `conflict` flag that `create_env`
never read. The pin lost purely because `compute_sv` sorts earlier. Now a git or
local pin outranks a pypi range for the same package, regardless of step order,
and the range is kept as a constraint the pinned build still has to satisfy. Two
pins that disagree remain a conflict, as do incompatible pypi ranges.

`create_env` now raises `DependencyConflictError` on a genuine conflict and
creates nothing, rather than building an environment holding a package some step
did not ask for. `aa-recipe deps` reports conflicts instead: inspecting a broken
recipe is when that command is most useful, so the text format grows a
`CONFLICTS` section and the machine formats warn, since a requirements file
lists one build per package and would otherwise read as a complete answer.

### Added: `ep_resample_to_geometry` (experimental)

`echopype.commongrid.resample_to_geometry` called directly, putting every
channel on one shared range geometry. Sample centres become bin edges and are
overlap-integrated in the linear domain before returning to dB, so it conserves
energy rather than interpolating.

This matters because a multi-frequency echosounder can record each channel at a
different sample interval, so the same `range_sample` index sits at a different
depth per channel. HB2407 records at 240, 252 and 256 us, a 6.7% divergence that
grows with range. Any step doing sample-level arithmetic across channels is
wrong on such data without this. `compute_mvbs` is unaffected, since it bins each
channel by its own `echo_range`, so the ML path needs nothing; the exposed case
is `hdbscan_detect_seafloor`, which differences channels.

Pick the geometry one of two ways. `target_channel` adopts an existing channel's
grid, aligning the channels but leaving the range axis about as long as it was.
Wiring the `target_grid` input from the new `build_range_grid` step sets an
explicit spacing instead, which is the only way to shorten the axis
substantially. `build_range_grid` exists because the resampler takes its target
as a DataArray rather than a number, which a params block cannot express;
producing it as a step output lets it move as a wired input.

One constraint worth knowing: the resampler returns a reduced dataset holding
only `Sv`, `echo_range`, `frequency_nominal` and `water_level`. It belongs on a
branch feeding seafloor detection rather than in the main chain, with
`ep_add_depth` re-run after it using the same parameters the main chain uses, so
the seafloor line keeps the vertical reference `create_seafloor_mask` compares
it against.

Together these make the clustering detector usable on a full survey for the
first time. HB1603 on a 5 m grid capped at 2100 m goes from 23.5 million points
to 652 thousand, resampling in 6 s and clustering in 103 s, and the resulting
line tracks `log_seafloor_detection_stats` within about 30 m at every decile
(p10/p50/p90 of 1359/1614/1824 m against 1383/1645/1856 m) instead of the 140 to
200 m overshoot seen without it.

The dependency is pinned to echopype commit `5bb8298f`, not a branch, so runs
stay reproducible and provenance records something checkoutable. That commit is
272 commits past the v0.11.1 tag; `resample_to_geometry` is not on PyPI.

### Added: `hdbscan_detect_seafloor`, a fourth swappable seafloor technique

A detection op that finds the seabed by clustering rather than by thresholding.
Every non-NaN `(ping_time, depth)` cell goes to HDBSCAN as a point described by
its per-channel Sv values, the dB differences against the first of those
channels, and its ping and depth position. The cluster with the greatest median
depth is taken as the seabed, and its shallowest point per ping becomes the
line.

It is a drop-in swap with `detect_seafloor`, `ep_detect_seafloor`, and
`read_seafloor_line`: same `seafloor_depth` output port, same 1-D `(ping_time,)`
shape in metres on `ds_Sv`'s own ping grid, so `create_seafloor_mask` and
everything after it are untouched. Only the step's `op:` and `params:` change.

- `min_cluster_size` (300) and `min_samples` (300) are HDBSCAN's own knobs: the
  smallest group of points that counts as a cluster, and how tightly packed a
  point's neighbourhood must be before it is a member rather than noise.
- `num_feature_channels` (2) is how many frequency channels, in the dataset's
  channel order, become clustering features.
- `offset_m` (1.0) moves the line up through the water column, covering
  detection error and the near-bottom dead zone.
- `range_sample_start` (0) and `range_sample_end` (null) narrow the vertical
  axis before clustering. This is the range limit the detector's own feature
  builder documents as its remedy for the memory cost of a full grid.
- `plot` (false) shows the detector's diagnostic echogram and per-cluster plots.
  It is off by default because those plots block on an open window, which would
  hang a headless or Dask/Prefect/Batch run rather than fail it.

The op reads its vertical axis from `ds_Sv`, taking the first channel and first
ping of `depth`, so put it downstream of `ep_add_depth`. Pass `echodata` only if
that step has not run. Per-ping variation in depth (heave) is not carried into
the clustering either way.

Backed by `seabed_detection.detect_seafloor_hdbscan`.

**Known limitation: it does not scale to a full survey grid.** Clustering cost
grows with pings times range samples, and the failure mode is memory
exhaustion, not slowness. On HB1603, 1548 pings by 15207 range samples, all
23.5 million points reached HDBSCAN and the worker was killed after 26 minutes
on a 16 GB machine; around half a million points completes in under a minute
using about 2 GB. `range_sample_start` / `range_sample_end` are the lever, and
`crop_range` upstream helps too. Note that a survey recorded well past the
seabed also gives the deepest-cluster rule a large field of below-bottom noise
to choose from, so narrowing the window is a correctness measure as much as a
performance one.

**Known limitation: no coverage guard.** `read_seafloor_line` returns NaN for
pings its line does not cover, and `create_seafloor_mask` masks those pings away
entirely, so a partial line shows up as missing data and `min_coverage` can turn
it into a hard failure. This op has no equivalent. It interpolates the detected
line and then back- and forward-fills it across the whole ping range, so a run
that only found the seabed under part of the survey still returns a full,
plausible-looking line.

**Known limitation: bottom multiples, and parameter sensitivity.** Because the
seabed is the cluster with the greatest median depth, and a bottom multiple sits
at roughly twice the seabed's depth, the multiple wins that comparison whenever
clustering resolves it as its own cluster. This is not hypothetical. On a 100
ping EK60 test file whose seabed is near 200 m (echopype's `basic` detector puts
it at 203 m, and the 190-215 m band is visibly elevated),
`min_cluster_size`/`min_samples` of 300/300 and 900/70 both returned roughly
400 m, the multiple, while 5000/1000 returned 197 m. The defaults are a starting
point, not a tuned setting, and nothing in the output distinguishes the two
cases. Tune both against data you can check, and compare the line against
`ep_detect_seafloor` or a `.evl` line before relying on it for a survey.

### Changed — `read_seafloor_line` selects its line files by the run's time window

`evl_path` now accepts a folder of Echoview exports as well as a single `.evl`
file, and the op takes `file_time_start` / `file_time_end` — the same window that
already selects the raw files. The line files whose names span that window are
read and concatenated into one line before interpolation, so changing the window
no longer leaves the seafloor pinned to whichever file the recipe happened to
name. Both params are optional and a single `.evl` path keeps working unchanged
(the window is ignored for it — naming one file is an override, not a candidate
set).

Selection is name-based, from the `d{YYYYMMDD}_t{HHMMSS}-t{HHMMSS}` stamp
Echoview writes, so no line data is read or downloaded to filter. A file's span
runs from its own start stamp to the **next** file's, not to the end stamp in its
own name: that end stamp under-reports the line's real last point by about one
raw file's duration, so trusting it would drop the export straddling the window
start and leave the leading pings with a NaN seafloor — which
`create_seafloor_mask` masks away entirely. The chronologically last file, which
no later file can bound, falls back to its own end stamp.

For a folder, `fingerprint_mode: checksum` hashes every `.evl` in it rather than
just the selected subset, so adding an unrelated line file invalidates the step —
the same trade-off `raw_input_folder` already makes.

The HB2407 example recipes are wired accordingly: `processing_lvl_2.yaml` takes
`seabed_line_folder` in place of `seabed_line_path`, plus `file_time_start` /
`file_time_end` and a `seabed_line_max_gap_s` (default 600 s) that stops a
combined line from interpolating a straight seafloor across a survey-leg gap.
The four parent recipes declare the window as a top-level input and pass it to
both the level-1 and level-2 includes. `min_coverage` on that step goes from
`0.0` to `0.99`: with the line selected by the same window as the raw files,
full coverage is now the expectation and a shortfall should fail the run.

### Fixed — a failed run reports the error that actually failed it

A run that failed inside a step could report an unrelated `PermissionError`
naming a scratch directory, with no step attribution and nothing in the log
about how far the step got. Three separate defects combined to produce that.

- Temp-dir cleanup ran unguarded in the run's `finally` block, so an error
  raised while removing the scratch dir replaced whatever the run was already
  failing with. It is now caught and recorded as a warning in `result.logs` and
  the run log; scratch left on disk never decides a run's outcome. Cleanup also
  moved ahead of the log close and upload so its warning still reaches
  `standard_out.txt` and the bucket.
- The `shutil.rmtree` error handler assigned `stat.S_IWRITE` to the failing
  path. That is `0o200` exactly: on POSIX it strips read and execute from a
  directory, so the immediately following retry of `os.scandir` fails with
  EACCES naming that path, converting any transient removal error into a
  permanent one and discarding the original. The handler now grants read and
  write (plus execute for directories only) by OR-ing onto the existing mode,
  and fixes up the parent as well, since unlinking needs write and execute
  there. Shared as `aa_recipe_manager.fsutil`.
- `_cleanup_temp_dir` retried only the transient Windows lock but raised every
  other `OSError` on the first attempt; that behaviour is kept, and is now the
  documented contract rather than an accident of the `winerror` check.

### Added — failure diagnostics

- A failing task's captured stdout is no longer discarded. Tasks return their
  `log_text` only on success, so the output of the step that actually failed
  never reached the log. It is now attached to the exception and flushed to the
  run log under a `=== step <id> FAILED ===` header.
- Failed steps report their real elapsed time instead of a hardcoded `0.00s`,
  which had made a step that ran for minutes look like it failed instantly.
- `aa-recipe run` prints the original exception behind a
  `PipelineExecutionError`, the `__cause__`/`__context__` chain behind any
  error, and a full traceback under `--log-level DEBUG`. The traceback is gated
  on the level actually requested on the command line, not on
  `logging.isEnabledFor`: importing echopype calls
  `logging.disable(logging.WARNING)`, a process-global mute that makes that
  check return False even at root level DEBUG, so a run launched with
  `--log-level DEBUG` was told to re-run with `--log-level DEBUG` and never got
  its traceback.

### Added — `aa-recipe doctor`

Environment report for comparing a machine where a recipe works against one
where it does not. Prints each AA-SI package's version and, for git installs,
its commit id; python and platform; uid, gid and umask; total and available RAM
alongside echopype's swap threshold (`total * 0.4`), which decides whether large
arrays are converted in memory or through a temporary zarr store; the resolved
run config; and for every local configured path the free space, filesystem, and
a write probe that creates the same nested directory shape a zarr store does
(`<store>.zarr/Sonar/Beam_group1/backscatter_r`), reports the resulting modes,
and removes it again.

### Added — `read_seafloor_line` op (Echoview `.evl` seabed lines)

Takes the seafloor from a hand-verified Echoview line file instead of detecting
it from the Sv data. It emits the same `seafloor_depth` output port, 1-D over
`ping_time`, as `detect_seafloor` and `ep_detect_seafloor`, so it is a drop-in
swap: only the step's `op` and `params` change, and `create_seafloor_mask` and
everything downstream stay as they are.

- `evl_path` is a `path` param with `fingerprint_mode: checksum`, so re-exporting
  or hand-editing the line invalidates the cached step while merely moving the
  file does not. Remote (`gs://`) line files are read in place.
- Alignment onto the ping grid is controlled by `max_gap_s` (widest hole in the
  line to interpolate across) and `edge_extend_s` (how far past the line's ends
  its depth is held, default `0.0` — no extrapolation). Pings the line does not
  cover come back NaN, and `create_seafloor_mask` then rejects every sample in
  those pings, so the step prints its ping coverage and `min_coverage` can turn
  a shortfall into a failed run.
- `vertical_reference` and `depth_offset_m` reconcile the line's vertical datum
  with `ds_Sv`. Backed by `aa_si_utils.utils.read_seafloor_line_evl`.

The HB2407 example recipe now uses it: `processing_lvl_2.yaml` takes a new
`seabed_line_path` input, its `detect_seafloor` step reads the line file (with
the `ep_detect_seafloor` version kept alongside, commented, as the alternative),
and the seafloor mask is back in `combine_masks`. Its `seafloor_buffer_m` drops
from 100 m to 5 m — the seabed in that line sits at 55-71 m, so a 100 m buffer
would have masked away the entire dataset.

### Changed — BREAKING: `output_dir` renamed to `user_cache_dir`

The per-user cache-root setting is now named `user_cache_dir` everywhere it was
`output_dir`: the run-config key, the `--user-cache-dir` CLI flag (formerly
`--output-dir`), the `api.execute` / `execute_batch` / `clean` / `explain_cache`
keyword argument, and `ExecutionResult.user_cache_dir`. This removes the
one-letter confusion with `outputs_dir` (the separate user-facing images/logs
directory). There is no backward-compatible alias: a config using `output_dir`
now errors with "unknown key", and `--output-dir` is no longer accepted — update
configs and scripts to `user_cache_dir` / `--user-cache-dir`. (The unrelated
`output_dir` parameter of the `download_ncei_data` op is unchanged.)

### Changed — BREAKING: `fingerprint_contents` replaced by `fingerprint_mode`

The boolean `fingerprint_contents` on a path input/param is gone, replaced by
`fingerprint_mode`, which picks *which* signal folds into the cache key: `off`
(default, path string only), `names`, `size`, `checksum`, or `auto` (names+size
locally, names+checksum remotely). The closest equivalent of the old
`fingerprint_contents: true` is `fingerprint_mode: auto`.

Two related changes to what a non-`off` mode hashes: the target's **path is no
longer part of the key** (its content identity travels separately), so the same
files under a moved or renamed folder now hash identically; and **mtime is never
included**, since re-uploading or re-copying identical bytes changes it and would
false-miss. Locally that means `auto` keys on size, so a same-size edit to a
local input no longer invalidates — use `fingerprint_mode: checksum` where that
matters.

There is no backward-compatible alias, and declaration blocks (`inputs:`,
`params:`, and spec ports) now **reject unknown keys** rather than ignoring them:
a recipe still saying `fingerprint_contents` fails validation instead of silently
falling back to path-only keying. This also catches ordinary typos in those
blocks. Not yet migrated: the AA-SI_Workbench builtin recipes
(`byo_folder_example.yaml`, `gcs_bucket_example.yaml`, `pipeline_modified.yaml`,
`processing_levels_pipeline_gcs.yaml`) still carry the old key.

### Fixed — a run no longer leaves process-global state behind

Under the CLI the process belongs to the run, so a leaked matplotlib backend or
a mutated environment cost nothing. Called in-process through `api.execute` (a
notebook, or a long-lived service embedding the executor) they are the caller's,
and they used to survive the run.

- **matplotlib backend is restored.** Plotting ops switch the process-global
  backend to a headless one so a figure never touches a GUI toolkit from a
  worker thread; that switch was permanent and `force=True`. The run now hands
  the caller's backend back on the way out, including handing back matplotlib's
  "not chosen yet" sentinel when matplotlib is first imported mid-run, so the
  next plot auto-selects instead of silently inheriting `Agg`. The guard reads
  the setting without resolving the sentinel, which would itself select a GUI
  toolkit. No-op when matplotlib was never imported (the CLI case).
- **`MPLBACKEND` is only set inside a spawned worker process.** The Dask and
  Prefect dispatchers set it unconditionally, which for a *thread* worker meant
  writing it into the caller's own environment, permanently. `WorkerContext`
  now carries the client PID so a worker can tell the two apart.
- **`sys.stdout` / `sys.stderr` routing is reference-counted.** Save/restore per
  run only survived strictly nested runs: two runs overlapping on different
  threads had the first to finish restore the real stream out from under the
  second, which then left its own dead router installed for good. Overlapping
  runs now share one router (routing is per thread, so this is correct) and the
  streams are restored once the last of them exits.
- **The tiered store is built once per process.** `WorkerContext.open_store`
  memoized without a lock, so under a threaded backend two tasks could each
  build a store. Each kept its own hit-tier bookkeeping, and the one that lost
  the race took its step's tier with it: `manifest.json` could report a survey
  hit as a user hit, and `recovered_raw_inputs` could miss the sidecar it was
  meant to find. Now double-checked under a lock.

### Added — faster remote checkpoint upload (staged parallel put)

Writing a zarr checkpoint to a bucket by streaming `to_zarr` object-by-object
measured ~0.9 MiB/s on a 2.8 MiB/s uplink — a third of the link — because
xarray writes chunks and the many small metadata objects mostly serially.

- Stores whose estimated size is under a threshold are now written to local
  scratch and bulk-uploaded with `fs.put(recursive=True)`, which parallelizes
  the per-object PUTs (~2.5x faster on a real 398 MiB EchoData checkpoint). The
  reloaded store is byte-identical; only the transport changes.
- Larger stores stream straight to the bucket with no local copy, so a survey
  bigger than local disk still writes. The threshold is estimated *uncompressed*
  bytes (actual disk use is smaller by the compression ratio), defaults to 8 GiB,
  and is set with `AA_RECIPE_CHECKPOINT_STAGE_MAX_BYTES` (`0` = always stream).
- Applies to EchoData, `xr.Dataset`, and `xr.DataArray` remote zarr writes.

### Added — run timing and concurrent-run debuggability

- `run` prints the total wall-clock time and the executor/concurrency actually
  in force; per-step and whole-run times are recorded in `manifest.json`
  (`elapsed_seconds`), and a step's checkpoint-write share is split out as
  `save_seconds`.
- The run log names the executor (and Dask dashboard URL), fences each step, and
  labels each mapped-chain instance; stdout/stderr capture is now thread-routed
  so concurrent steps no longer lose or cross-attribute each other's output, and
  every write is flushed so an interrupted run still shows where it stopped.
- `--dask-workers N` is now the concurrency (N slots), not `N x cores`.
- `run --keep-temp` leaves the run-scoped scratch (exe_temp) in place instead of
  deleting it at run end, so a slow step can be profiled against its real
  intermediate inputs.

### Added — segment-parallel & parameter-parallel execution (Stage 8)

Recipes can now express fan-out / fan-in with `map_over`, `sweep`, and
`collect`. All three were already modeled and folded into the cache hash; this
stage makes them execute, generate code, validate, and checkpoint.

- **`map_over: ${step.output}`** runs a step once per element of an upstream
  list output. Consecutive steps sharing the same source form a *mapped chain*:
  within it, `${_item}` is the current element and inter-step references
  resolve to that element's instance (a child element context over the runtime
  context). A non-list source runs the chain once (single-item transparency).
- **`sweep`** runs a step once per parameter combination — `zip` (positional)
  or `grid` (cartesian) — declared in the documented flat form
  (`sweep: {param: [...], mode: zip}`) or the explicit `param_lists:` form.
  `map_over` + `sweep` on one step takes the outer product.
- **`collect: ${step.output}`** gathers all instance outputs of a mapped/swept
  step into a list for a downstream fan-in step (wired explicitly or auto-bound
  to a `many: true` input port named after the collected output).
- **Per-instance content-addressed checkpoints:** each instance is its own
  `<step_id>/<instance_hash[:8]>/` entry, where the instance hash folds the
  step's base hash with a discriminator (the sweep params, and the mapped item
  value when JSON-serializable — e.g. a file path — else the ordinal index).
  Identical items/params dedupe across runs; on resume only missing instances
  recompute. Hashable-item map instances become independently survey-tier
  addressable.
- **Validation (FR-14.6 / FR-18.3):** `collect` must target a mapped/swept
  step; `map_over` warns when its source is not list-typed; sweep params must
  be declared and absent from `params`, and `zip` lists must be equal length;
  `${_item}` requires `map_over`. Dry-run emits a **sweep-purity warning**
  (FR-18.7) when a swept step declares the same type as both input and output.
- **Code generation & dry-run:** the notebook backend emits `for` loops for
  mapped/swept chains (accumulating each member's outputs into lists the
  collector reads); `dry-run --visualize` tags mapped/swept/collector nodes and
  draws the `map_over` / `collect` fan-out edges dotted.
- **`map_over` on an `include` entry (FR-14.4):** fans an entire included
  sub-workflow out once per segment — every included step inherits the source
  and the sub-recipe's entry input binds to `${_item}` via `input_overrides`.
- **New `merge_datasets` built-in op** (`aa_si_utils.utils.concat_datasets`):
  the reconsolidation / fan-in target that concatenates a collected list of
  Datasets along a dimension (default `ping_time`).
- **New example recipes:** `machine_learning_sweep.yaml` (a `min_cluster_size`
  sweep + `collect` ensemble over the existing HDBSCAN ops) and
  `parallel_per_file_mvbs.yaml` (per-file `map_over` Sv→MVBS with a
  `merge_datasets` fan-in — the segment-parallel analogue of
  `processing_levels_pipeline.yaml`).

Sequential executor only; distributed (Dask/Prefect) fan-out remains Stage 9.

### Added — regenerate missing outputs

A step can now regenerate its user-facing artifacts (plots, logs, reports) when
they are absent from the current run's outputs directory, even on a cache hit.

- **Per-step `regenerate` attribute** (sibling of `checkpoint:`): `if-missing`
  re-runs the step only when a recorded artifact is missing; `always` re-runs
  every run; unset / `never` keeps the cached-skip behavior. Works for sink
  steps (cheap — upstream loads from cache, only the render re-runs) and data
  steps (the step recomputes, since the artifact is a side effect of running).
- **`--regenerate [auto|off|sinks|all]`** (run-level, replaces the removed
  `--regenerate-outputs` flag / `regenerate_outputs=` API argument): `auto`
  (default) honors each step's attribute; `off` regenerates nothing; `sinks`
  forces every sink step (the old flag's behavior); `all` forces every
  artifact-emitting step, data steps included.
- Steps now record the artifact paths they wrote (relative to the outputs dir)
  in their checkpoint/marker sidecar (`artifacts` field), so a later run can
  verify presence before skipping. A sidecar with no recorded artifacts —
  either a pre-feature entry (`None`) or an empty list from an older plotting
  lib that didn't report its paths — is treated as unverifiable for a sink /
  side-effect step, so it regenerates and self-heals. A non-sink data step may
  legitimately emit nothing, so for it an empty list means "present".

### Changed — tiered content-addressed cache (Stage 7)

**BREAKING (cache layout): all existing checkpoint caches are invalidated.**
Checkpoint addressing flipped from a flat `step_id` scheme to content
addressing keyed on the per-step Merkle hash, and the hash policy changed (see
below). The on-disk/GCS layout is `<root>/<step_id>/<hash[:8]>/meta.json`
with artifacts under `<hash[:8]>/<run_id>/<zarr|json|other>/<out_name>.<ext>`.
The path components are kept deliberately short (an 8-hex hash key, a compact
`run_id`, `zarr`/`json` format subdirs, and an output-name-only artifact
filename) so deeply-nested Zarr stores with long internal variable names stay
under Windows' 260-char `MAX_PATH` limit; use a short local cache root, or
enable Windows long-path support, if you still hit the limit under a very deep
directory. Old per-`step_id` entries are ignored — run `aa-recipe clean --all`
once to sweep them, or start a fresh cache prefix.
The step id sits at the **top level** so the cache stays browsable by step
name (`ls` shows `combine_raw/`, `compute_sv/`, …); the short hash component
disambiguates different computations of the same step and keeps deeply-nested
Zarr stores under Windows' 260-char `MAX_PATH` limit. The *full* step hash is
the authoritative identity in each entry's sidecar and is validated on every
read, so content is still addressed by the full hash and a (astronomically
unlikely) short-hash collision degrades to a cache miss, never a wrong result.
Trade-off: two *differently named* steps with an identical computation no
longer share one entry (forks keep step ids, so shared subgraphs still dedupe).
Point your config's `user_cache_dir` at a **per-user** cache root (e.g.
`gs://…/users/<you>/cache`) rather than a per-run directory so your own runs
and forked recipes dedupe against each other.

- **Hash policy hardening:**
  - Remote input fingerprints prefer content checksums (`md5Hash`/`crc32c`/
    `ETag` from the same fsspec HEAD/LIST) over size+mtime — re-uploading an
    identical raw file no longer invalidates downstream checkpoints (on GCS,
    mtime is upload time). Unverifiable remote inputs now degrade to a
    guaranteed *miss* (unique nonce) instead of a possible stale hit.
  - Op identity uses a new spec `cache_key` (pinned to the current op name in
    every builtin spec) plus explicit `version` fields on specs and
    implementations — renaming an op or moving its callable is now
    cache-neutral; bump `version` when behavior changes. `CustomSpec` gains
    the same fields.
  - New recipe-level `execution.cache_epoch` salt: bumping it deliberately
    invalidates every cached result for the recipe.
  - Fingerprint payloads are persisted in each sidecar (schema v2, with
    `run_id`/`created_at`/recipe identity), powering `explain-cache`.
- **Tiered `[user, survey]` cache:** new `survey_cache_dir` config key /
  `--survey-cache-dir` flag adds a shared read tier; first hit wins. Writes go
  to the user tier unless `--cache-write-tier survey` marks a *curated* run
  (reads+writes only the survey tier; rejects pickle artifacts; bucket IAM is
  the enforcement). Side-effect markers stay user-tier unconditionally. A
  fork of a curated recipe automatically reuses the unchanged upstream steps
  from the survey tier and stores only its changes in the user tier.
- **Run manifest:** every run writes `<outputs>/manifest.json` — per-step
  disposition (`computed` / `hit-user-cache` / `hit-survey-cache` / `pruned`
  / `marker`), absolute artifact URIs, timings, tier roots, and status
  (written on failures too).
- **`explain-cache`** (new CLI command + `api.explain_cache`): reports, per
  step, which tier hits — and on a miss, diffs the nearest stored entry's
  fingerprint payload against the recomputed one to name the exact divergent
  field (param value, input checksum, epoch, upstream change).
- **Curated provenance + warn-only environment check:** curated runs publish
  their provenance to `<survey_cache_dir>/provenance/{recipe}@{run_id}.json`
  and stamp every sidecar with the ref; user runs that hit the survey tier
  compare their environment against it and *warn* on version mismatches
  (prominently for op-implementing packages) — never blocking the hit.
  Mismatches are recorded in the result and manifest.
- `aa-recipe clean` now honors the run config (`--config` / auto-discovery)
  for `user_cache_dir` and `storage_options`; `--stale` only removes entries
  belonging to the given recipe (a content-addressed root can host many);
  `--all` also sweeps legacy (pre-content-addressing) cache directories.
- Curated partial runs should use `--checkpoint-mode eager` (or per-step
  `checkpoint:` marks) so intermediate levels are actually persisted to the
  survey tier.

### Fixed
- EchoData checkpoints to a remote (`gs://`) cache were silently written to a
  local relative directory instead of the bucket (echopype 0.11.1's
  `EchoData.to_zarr` hands the protocol-stripped fsspec mapper root to
  `xarray.to_zarr`). The checkpoint writer now streams the EchoData's xarray
  datatree directly to the bucket — the combined survey is never staged on
  local disk — with a local-write-then-upload fallback for EchoData stand-ins
  without a datatree. `xr.Dataset`/`DataArray` remote checkpoints were already
  correct (they use `xarray.to_zarr` with `storage_options`).

### Added
- Optional Google Cloud Storage backing for the three run storage locations —
  the checkpoint cache (`--user-cache-dir`), the `exe_temp` scratch dir
  (`--temp-dir`), and the user-facing outputs dir (`--outputs-dir`) — each may
  now be a local path or a `gs://` URL. Set independently; all default to local.
  Install the `gcs` extra (`pip install aa-recipe-manager[gcs]`); credentials
  come from Application Default Credentials.
- `StorageLocation` seam (`aa_recipe_manager.storage`): one code path where a
  local path stays plain `pathlib` and an fsspec URL routes through the matching
  filesystem. Consumers that only understand local paths fail loudly on a remote
  location instead of silently writing to a mangled `gs:/bucket` directory.
- New `execute()` keyword arguments `temp_dir` and `storage_options`; new CLI
  flags `--temp-dir` and `--outputs-dir` on `aa-recipe run`.
- Remote-aware checkpoint fingerprinting and path-param validation: `gs://`
  inputs skip local existence/mkdir checks and are fingerprinted via fsspec,
  degrading to a warning (not a crash) when credentials/drivers are absent.
- Optional Google Cloud Storage backing for the three run storage locations —
  the checkpoint cache (`--user-cache-dir`), the `exe_temp` scratch dir
  (`--temp-dir`), and the user-facing outputs dir (`--outputs-dir`).
- `gs://` support extended to **data inputs**: recipe path inputs
  (`raw_input_folder`, `cal_input_folder`, `line_file_path`) may be local paths
  or `gs://` URLs, detected by scheme (no recipe flag). The global
  `storage_options` dict now also reaches ops (via a new
  `ExecutionContext.storage_options` field) and authenticates remote-input
  fingerprinting; credentials default to Application Default Credentials.
  Remote raw files are downloaded one at a time to local scratch, processed,
  and deleted before the next — local disk holds ~1 raw file at a time, so a
  survey too large for the workstation disk can still be processed. New
  `example_recipes/gcs_bucket_example.yaml` demonstrates the flow.
- Per-user run-config file (`aa_recipe_manager.config`): the `run` command reads
  `user_cache_dir`, `temp_dir`, `outputs_dir`, `storage_options`, and input defaults
  from a git-ignored config file so environment-specific bucket paths stay out
  of the shared recipe. Auto-discovery (first found wins): `--config PATH` >
  `$AA_RECIPE_CONFIG` > per-recipe `<recipe_stem>.config.yaml` beside the recipe
  (lets recipes sharing a directory target different buckets) > generic
  `./aa-recipe.config.yaml` > `~/.config/aa-recipe/config.yaml`. Value
  precedence: CLI flag > config file > recipe default > built-in. See
  `example_recipes/aa-recipe.config.example.yaml`.
- Optional filename-datetime filtering for provided raw folders
  (`file_time_start` / `file_time_end` on `initial_setup` and
  `generate_standardized_cal_mapping`): restrict processing to files whose
  `D{YYYYMMDD}-T{HHMMSS}` name stamp falls in a window. Name-based, so remote
  files outside the window are never downloaded. `api.clean()` gained a
  `storage_options` argument for parity with `execute()`.
- Project scaffold customized from AA-SI Python template

### Changed
- Checkpoint sidecar artifact paths are now stored relative to the cache root
  (POSIX separators), so a cache directory/prefix is relocatable (e.g. sync a
  bucket cache down and point `--user-cache-dir` at the local copy). Legacy caches
  with absolute artifact paths still load.
- The `execute()` re-export now forwards `checkpoint_mode`, `checkpoint_steps`,
  and `checkpoint_format` (previously silently dropped).
- Remote outputs dir: per-step logs are captured in-memory and uploaded once at
  the end of the run (object stores cannot append); `checkpoint_format="netcdf"`
  is rejected for a remote cache (HDF5 needs seekable writes — use `zarr`).
- Package renamed to `aa-recipe-manager` (import as `aa_recipe_manager`)
- Core dependencies: pydantic, ruamel.yaml, click, nbformat
- CLI entry point (`aa-recipe`, with `aa-recipe-manager` compatibility alias)
- Full directory structure matching the layered architecture (model, parser, registry, resolver, provenance, tracker, generator, executor, orchestrator)
- Development tooling: ruff, mypy, pytest, pre-commit
- Optional dependency groups for dask and prefect executors

### Changed
- Preferred CLI command is now `aa-recipe`
- Legacy `aa-recipe-manager` command remains available as a compatibility alias

## [0.1.0] - YYYY-MM-DD

### Added
- Initial release
- Basic package structure with src layout
- Development tooling (pytest, ruff, mypy, pre-commit)

<!--
=============================================================================
CHANGELOG GUIDELINES
=============================================================================

When adding entries, use the following categories:
- Added: for new features
- Changed: for changes in existing functionality
- Deprecated: for soon-to-be removed features
- Removed: for now removed features
- Fixed: for any bug fixes
- Security: in case of vulnerabilities

Each release should have a version number and date in the format:
## [X.Y.Z] - YYYY-MM-DD

Link definitions should be added at the bottom (optional)
