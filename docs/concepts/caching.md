# Checkpoints and caching

`aa-recipe run` can save a step's result to disk, a **checkpoint**, keyed by a
hash of everything that determines it: the op and its version, its parameters,
its inputs, and the hashes of the steps upstream of it. A later run that would
compute the same thing loads the checkpoint instead. So:

- an interrupted run resumes from the last checkpointed steps;
- changing one parameter re-runs only the steps it affects;
- per-file chains are cached per file.

A recipe input counts by the value a step uses, wherever that value was set:
the recipe's `default`, `inputs:` in a run config, `--input`, or a value set in
the client. Writing a value you tried with `--input` into the recipe as its
default keeps every result cached since this rule (2026-11-30).

Checkpoints saved before this rule recorded only the values a run passed. They
are still found: when a step has nothing at its hash, the run looks at the hash
the earlier rule gives and uses an entry there. The run then also records that
entry under the current hash, as a small alias file that points at the same
data, so later runs find it at the current hash whatever way the value is set.
Try a value with `--input`, run once, then write it into the recipe as the
default: the next run still loads every step. Previews, `step_artifacts` and
`explain-cache` only read; they record nothing. The run log and the run
manifest list the steps served by earlier entries and the steps recorded, and
`clean --stale` keeps an earlier entry an alias points at. If the earlier entry
is deleted, the alias stops counting and the step computes again. A run with
`--force` computes everything and saves it under the current hash.

A step whose wiring (`inputs:`) reads an input left at its default has no
earlier entry to fall back on, since the earlier rule did not pass that value to
the step at all. It computes once, with the steps after it.

A fingerprinted folder input left at its default was hashed by name under the
earlier rule, not by its contents, so an entry saved then may hold the result
of other contents. It is not used: the step computes once, with the steps
after it. The exception is a step whose op param fingerprints the same folder
the same way, which put the contents in the earlier hash too; its earlier
entry is still used. From then on the folder is tracked: add or change a file
and the step computes again.

Checkpoints go under `--user-cache-dir` (default `./recipe_cache`), which can
be a local folder or a `gs://` bucket.

## Which steps are checkpointed

The run's **checkpoint mode** picks a default, and a step's own `checkpoint`
key overrides it:

| Mode | Saves |
| --- | --- |
| `explicit` (default) | Only steps marked `checkpoint: always` or `checkpoint: save` |
| `eager` | Every step |
| `terminal` | Steps nothing else reads, plus `save` steps among them |
| `none` | Nothing except `checkpoint: always` steps |

| Step key | Effect |
| --- | --- |
| `checkpoint: always` | Saved under every mode |
| `checkpoint: save` | Saved under every mode except `none` |
| `checkpoint: never` | Never saved |

```bash
aa-recipe run my_recipe.yaml --checkpoint-mode eager
aa-recipe run my_recipe.yaml --checkpoint compute_sv      # one more step
aa-recipe run my_recipe.yaml --no-checkpoints             # read and write nothing
```

Checkpoint the expensive results worth reusing, such as Sv and gridded MVBS,
and leave cheap or very large intermediates unsaved. Data is stored as Zarr by
default (`--checkpoint-format netcdf` or `pickle` for objects Zarr cannot
hold).

## Empty files of a windowed run

A step that selects a time window, such as `select_ping_time_range` with
`allow_empty`, returns nothing for a file the window misses, and every later
per-file step is then empty for that file too. A saved per-file step keeps no
entry for such a file. The file is listed in one small index for the step,
under `_empty_index/` in the cache folder, and counts as cached everywhere an
entry would: previews, `--only` runs and reruns. `aa-recipe artifacts` says
how many files of a step are empty.

## Plots and files

A step that writes a figure or a file is skipped like any other when its
result is cached. `regenerate: if-missing` on the step re-creates the file when
it is missing from the current outputs folder, and `--regenerate sinks` or
`--regenerate all` forces it for a whole run.

## Inspecting and cleaning the cache

```bash
aa-recipe explain-cache my_recipe.yaml          # which steps would load, and why the rest would not
aa-recipe clean my_recipe.yaml --stale --dry-run
aa-recipe clean my_recipe.yaml --all
```

## The shared survey cache

Computing Sv for a whole cruise once and sharing it saves everyone that time.
A run reads two cache tiers in order: the user's own (`--user-cache-dir`), then
a shared **survey** cache (`--survey-cache-dir`, usually set in the
[config file](../reference/config.md)). A curated run writes the survey tier
with `--cache-write-tier survey`, and bucket permissions decide who may.

For an analysis to load the survey's results, its steps up to that point must
hash exactly as the survey run's did: the same ops, parameters and wiring. The
[HB1603 dive analysis](../levels/hb1603-dive-analysis.md) is built this way.

Bumping `execution.cache_epoch` in a recipe deliberately invalidates every
cached result for it.
