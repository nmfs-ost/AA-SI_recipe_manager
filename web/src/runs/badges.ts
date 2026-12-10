/**
 * Status marks per step: the preview's prediction joined with a run's actual
 * status by step id (front end doc 3.3).
 *
 * Pure. diagram/buildView.ts puts the result into node data.
 */
import { stepNodes, type Graph, type GraphInclude } from '../api/graph';
import type { Preview, StepPreview } from '../api/models';
import { plural } from '../text';
import { windowText } from './progress';
import { type RunState, type Settled, type StepRunState, type StepStatus } from './reducer';
import {
  CHAIN_NOT_NEEDED_TITLE,
  LOADED_SURVEY,
  LOADED_USER,
  NO_DATA_TITLE,
  NOT_NEEDED,
  SKIPPED_CACHED,
} from './wording';

export type Predicted = 'survey' | 'user' | 'marker' | 'compute' | 'skipped' | 'pruned' | 'untargeted' | 'unknown';

export interface StepBadge {
  /**
   * Outline, from the preview; while a run goes, from the preview it was
   * started with, else from its plan event.
   */
  predicted: Predicted | null;
  /** Fill, from the run shown. */
  actual: StepStatus | null;
  /**
   * The files done of those with work, or the instances done, of a mapped
   * step; null for a settled step and for one that is done, whose own counts
   * can differ from its chain's.
   */
  progress: { done: number; count: number | null; title?: string } | null;
  /** Why the run has nothing to compute for a mapped step, as a tooltip. */
  settled?: string | null;
  /** What a step's time window left of the files: "6 of 3322", and the sentence that explains it. */
  narrowed?: { text: string; title: string } | null;
  /** The tier holding a result for the current hash (first in read order). */
  saved: 'S' | 'U' | null;
  /** A result is written by the run previewed: a pinned target, or a step the recipe checkpoints. */
  willSave: boolean;
  /** The recipe checkpoints the step (`checkpoint: always`). */
  checkpointed: boolean;
  /** The shown result's hash differs from the preview's (FR-54). */
  stale: boolean;
  /** The survey tier holds the step (FR-52). */
  surveyBacked: boolean;
  /** A result for the current hash is on disk (savedOnDisk), so the echogram pane can draw it. */
  onDisk: boolean;
  /** Some instances of a fanned out step are held and not all, as "2 of 3". */
  partly: { count: number; of: number | null; withData: boolean } | null;
  /** The run going will compute or load the step, and has not started it yet. */
  waiting: boolean;
  note: string | null;
}

/** What a run plans for the steps it will get to: compute, load, or find already done. */
const PLANNED_TO_RUN: ReadonlySet<StepRunState['planned']> = new Set(['compute', 'load', 'marker']);

/**
 * Whether a step waits in a run that is going. Known only once the run's plan
 * names the step, so nothing waits before the plan arrives, and never a step
 * the run leaves out.
 */
export function waitingInRun(actual: StepRunState | undefined, live: boolean): boolean {
  return live && actual?.status === 'queued' && PLANNED_TO_RUN.has(actual.planned);
}

/** Map a planned disposition of either vocabulary (the preview's or the plan event's) to a mark. */
export function predictedOf(planned: string, tier: string | null): Predicted {
  switch (planned) {
    case 'load-survey':
      return 'survey';
    case 'load-user':
      return 'user';
    case 'load':
      return tier === 'survey' ? 'survey' : 'user';
    case 'compute':
    case 'marker':
    case 'skipped':
    case 'pruned':
    case 'untargeted':
      return planned;
    default:
      return 'unknown';
  }
}

const STATUS_TEXT: Record<string, string> = {
  pruned: SKIPPED_CACHED,
  skipped: SKIPPED_CACHED,
  untargeted: NOT_NEEDED,
  'load-survey': LOADED_SURVEY,
  'hit-survey-cache': LOADED_SURVEY,
  'load-user': LOADED_USER,
  'hit-user-cache': LOADED_USER,
};

/**
 * A planned disposition or step status as the client words it.
 *
 * Args:
 *   status: The preview's planned disposition, the plan event's, or a step status.
 *   tier: The tier a plan event's `load` reads from.
 */
export function statusText(status: string, tier: string | null = null): string {
  if (status === 'load') return tier === 'survey' ? LOADED_SURVEY : LOADED_USER;
  return STATUS_TEXT[status] ?? status;
}

/**
 * Statuses that read "nothing to compute" for a settled step, also when its
 * chain stopped early; a cache hit keeps its own words and marks.
 */
const SETTLED_STATUSES: ReadonlySet<StepStatus | null> = new Set<StepStatus>([
  'running',
  'skipped',
  'computed',
  'stopped',
]);

/** Why the run has nothing to compute for a step, as the inspector words it, or null. */
export function settledText(step: StepRunState): string | null {
  return step.settled && SETTLED_STATUSES.has(step.status) ? step.settled.text : null;
}

/** The run shown has nothing to compute for the step, though its chain may still be going. */
export function settledInRun(badge: StepBadge): boolean {
  return Boolean(badge.settled) && SETTLED_STATUSES.has(badge.actual);
}

/** The step runs now, with something to compute. */
export function runningNow(badge: StepBadge): boolean {
  return badge.actual === 'running' && !settledInRun(badge);
}

/** The tooltip of a settled step: "Cached in survey, 6 of 6 files". */
function settledTitle({ kind, text }: Settled): string {
  if (kind === 'not-needed') return CHAIN_NOT_NEEDED_TITLE;
  if (kind === 'no-data') return NO_DATA_TITLE;
  return text[0].toUpperCase() + text.slice(1);
}

/** Statuses of a step the run has done: computed, loaded, or skipped at run time. */
const DONE: ReadonlySet<StepStatus> = new Set(['computed', 'hit-user-cache', 'hit-survey-cache', 'marker', 'skipped']);

/** The chip of a mapped step: "2/6" files with work, or the instances done of a run without a forecast. */
function stepProgress(step: StepRunState | undefined): StepBadge['progress'] {
  if (!step || step.settled || DONE.has(step.status)) return null;
  const { work, instances } = step;
  if (!work) return instances.count === null ? null : { done: instances.done, count: instances.count };
  const { done, total, unit, checking } = work;
  if (!total) return null;
  return { done, count: total, title: `${done} of ${plural(total, unit)} ${checking ? 'checked' : 'done'}` };
}

/** A later step's saved result stands in for the step, predicted or actual. */
export function skippedCached(badge: StepBadge): boolean {
  return [badge.predicted, badge.actual].some((status) => status === 'pruned' || status === 'skipped');
}

/** The run target does not need the step, predicted or actual. */
export function notNeeded(badge: StepBadge): boolean {
  return badge.predicted === 'untargeted' || badge.actual === 'untargeted';
}

/** Steps the survey tier holds. */
export function surveyBackedSteps(preview: Preview | null): Set<string> {
  return new Set(
    (preview?.steps ?? []).filter((step) => step.held_by.includes('survey')).map((step) => step.step_id),
  );
}

/** Results a step's hash can be compared with: statuses that read or wrote one. */
const RESULT_STATUSES: ReadonlySet<StepStatus> = new Set(['computed', 'hit-user-cache', 'hit-survey-cache', 'marker']);

/** The run shown finished the step: it computed it, loaded it, or found it already done. */
export function doneInRun(badge: StepBadge): boolean {
  return badge.actual !== null && RESULT_STATUSES.has(badge.actual) && !settledInRun(badge);
}

/** The run's result for a step was made with another hash than the preview's (FR-54). */
export function staleResult(ahead: StepPreview | undefined, actual: StepRunState | undefined): boolean {
  return Boolean(ahead && actual?.hash && RESULT_STATUSES.has(actual.status) && actual.hash !== ahead.step_hash);
}

/** Instances of a fanned out step that may hold data, when the preview knows some to be empty. */
function instancesWithData(ahead: StepPreview): number | null {
  if (!ahead.instances_empty || ahead.instances === null) return null;
  return ahead.instances - ahead.instances_empty;
}

/**
 * The tiers holding a step's result: every instance, or for a fanned out step
 * with files known to be empty, every instance that may hold data.
 */
export function holdingTiers(ahead: StepPreview | undefined): string[] {
  if (!ahead) return [];
  if (ahead.held_by.length > 0) return ahead.held_by;
  const of = instancesWithData(ahead);
  if (!of) return [];
  return Object.entries(ahead.instances_held_data)
    .filter(([, count]) => count >= of)
    .map(([tier]) => tier);
}

/**
 * Instances of a fanned out step some tier holds, when no tier holds them all.
 * Counted over the instances that may hold data (`withData`) when the preview
 * knows some to be empty, so a window's empty files do not count as missing.
 */
export function partlyHeld(
  ahead: StepPreview | undefined,
): { count: number; of: number | null; withData: boolean } | null {
  if (!ahead || holdingTiers(ahead).length > 0) return null;
  const of = instancesWithData(ahead);
  if (of !== null) {
    const count = Math.max(0, ...Object.values(ahead.instances_held_data));
    return count > 0 ? { count, of, withData: true } : null;
  }
  const count = Math.max(0, ...Object.values(ahead.instances_held));
  return count > 0 ? { count, of: ahead.instances, withData: false } : null;
}

/**
 * Whether a step's result for the current hash is on disk, so the echogram
 * pane can draw it.
 *
 * A tier holds it (holdingTiers), or some of its instances
 * (partlyHeld), or the run shown read it from one, or computed it and wrote
 * it. Whether the run wrote it comes from the preview it was started with
 * (pinned, will-save or saved); only without one is a target taken as
 * saved, since a run pins its target unless the recipe says checkpoint:
 * never. A result computed in memory only does not count, and nothing from a
 * run whose hash differs from the preview's does.
 *
 * Args:
 *   ahead: The step in the current preview.
 *   actual: The step in the run shown.
 *   start: The step in the preview the run was started with.
 *   targeted: The run was asked to run to the step.
 */
export function savedOnDisk(
  ahead: StepPreview | undefined,
  actual: StepRunState | undefined,
  start?: StepPreview,
  targeted = false,
): boolean {
  if (ahead && (holdingTiers(ahead).length > 0 || partlyHeld(ahead))) return true;
  if (!actual || staleResult(ahead, actual)) return false;
  if (actual.status === 'hit-user-cache' || actual.status === 'hit-survey-cache') return true;
  const written = start ? start.pinned || start.checkpoint !== 'memory-only' : targeted;
  return actual.status === 'computed' && written;
}

function savedLetter(step: StepPreview | undefined): 'S' | 'U' | null {
  const tier = holdingTiers(step)[0];
  if (tier === 'survey') return 'S';
  if (tier === 'user') return 'U';
  return null;
}

/**
 * What the marks read from a run: its step states, and whether it is still
 * going. Logs and warnings are left out, so log traffic does not change it.
 */
export interface RunMarks {
  steps: Record<string, StepRunState>;
  /** The run has no run_finished yet; its start preview, else its plan, then gives the outline. */
  live: boolean;
  /**
   * The preview the client started the run with. It resolves mapped steps
   * per instance, which the plan event cannot, so its outline wins.
   */
  preview: Preview | null;
  /** The steps the run was asked to run to, which it pins; absent when not known. */
  targets?: string[];
}

export function runMarks(run: RunState | null, preview: Preview | null = null): RunMarks | null {
  return run && { steps: run.steps, live: run.finished === null, preview, targets: run.started?.targets ?? [] };
}

/**
 * The marks of every step of a graph.
 *
 * Args:
 *   graph: The session graph.
 *   preview: The plan preview, or null before it loads.
 *   run: The marks of the run shown (runMarks), or null.
 */
export function stepBadges(graph: Graph, preview: Preview | null, run: RunMarks | null): Record<string, StepBadge> {
  const previews = new Map((preview?.steps ?? []).map((step) => [step.step_id, step]));
  const live = run?.live ?? false;
  const startPreview = new Map((run?.preview?.steps ?? []).map((step) => [step.step_id, step]));
  const started = live ? startPreview : new Map<string, StepPreview>();
  const badges: Record<string, StepBadge> = {};
  for (const node of stepNodes(graph)) {
    const ahead = previews.get(node.id);
    const actual = run?.steps[node.id];
    const atStart = started.get(node.id);
    let predicted: Predicted | null = ahead ? predictedOf(ahead.planned, ahead.tier) : null;
    if (atStart) predicted = predictedOf(atStart.planned, atStart.tier);
    else if (live && actual?.planned) predicted = predictedOf(actual.planned, actual.tier);
    const planned = atStart ?? ahead;
    const saved = savedLetter(ahead);
    const narrowed = actual?.narrowed;
    badges[node.id] = {
      predicted,
      actual: actual ? actual.status : null,
      progress: stepProgress(actual),
      settled: actual?.settled ? settledTitle(actual.settled) : null,
      narrowed: narrowed
        ? {
            text: `${narrowed.kept} of ${narrowed.total}`,
            title: windowText(narrowed.kept, narrowed.total, narrowed.unit),
          }
        : null,
      saved,
      willSave: saved === null && Boolean(planned && (planned.pinned || planned.checkpoint === 'will-save')),
      checkpointed: node.checkpoint === 'always',
      stale: staleResult(ahead, actual),
      surveyBacked: Boolean(ahead?.held_by.includes('survey')),
      onDisk: savedOnDisk(ahead, actual, startPreview.get(node.id), run?.targets?.includes(node.id) ?? false),
      partly: partlyHeld(ahead),
      waiting: waitingInRun(actual, live),
      note: planned?.note ?? null,
    };
  }
  return badges;
}

const SUMMARY: [Predicted, (count: number) => string][] = [
  ['survey', (count) => `${count} loaded (survey)`],
  ['user', (count) => `${count} loaded (user)`],
  ['marker', (count) => `${count} done`],
  ['compute', (count) => `${count} to compute`],
  ['skipped', (count) => `${count} ${SKIPPED_CACHED}`],
  ['untargeted', (count) => `${count} ${NOT_NEEDED}`],
  ['unknown', (count) => `${count} not yet known`],
];

/**
 * A sub-recipe's predicted marks counted, such as "9 loaded (survey), 2 to
 * compute, 3 skipped: cached", with pruned steps counted as skipped; '' before
 * any prediction.
 */
export function includeSummary(include: GraphInclude, badges: Record<string, StepBadge>): string {
  const counts = new Map<Predicted, number>();
  for (const id of include.steps) {
    const predicted = badges[id]?.predicted;
    const kind = predicted === 'pruned' ? 'skipped' : predicted;
    if (kind) counts.set(kind, (counts.get(kind) ?? 0) + 1);
  }
  return SUMMARY.filter(([kind]) => counts.get(kind))
    .map(([kind, text]) => text(counts.get(kind)!))
    .join(', ');
}

/** Statuses of a step the run does not use. */
const OUT_OF_RUN: ReadonlySet<StepStatus> = new Set(['untargeted', 'pruned']);

/**
 * A sub-recipe's progress in a run: "5 of 13 done", "complete" once every
 * member the run uses is done, or "failed"; null when the run uses none.
 * While mapped members run, their items are added, as "2 of 8 done, 150 of
 * 300 items", or the files of their chain, as "2 of 8 done, 2 of 6 files". A
 * member with nothing to compute counts as done while its chain runs, and
 * when the chain stops early.
 *
 * Args:
 *   include: The sub-recipe.
 *   steps: The run's step states by id.
 */
export function includeProgress(include: GraphInclude, steps: Record<string, StepRunState>): string | null {
  const members = include.steps.map((id) => steps[id]).filter((step) => step && !OUT_OF_RUN.has(step.status));
  if (members.length === 0) return null;
  if (members.some((step) => step.status === 'failed')) return 'failed';
  const done = members.filter((step) => DONE.has(step.status) || settledText(step)).length;
  if (done === members.length) return 'complete';
  const text = `${done} of ${members.length} done`;
  const mapped = members.filter(
    (step) => step.status === 'running' && !step.settled && step.instances.count !== null,
  );
  if (mapped.length === 0) return text;
  // The members of a chain share its files, so one of them speaks for it.
  const work = mapped.find((step) => step.work)?.work;
  if (work) return work.total ? `${text}, ${work.done} of ${plural(work.total, work.unit)}` : text;
  const items = mapped.reduce((sum, step) => sum + step.instances.done, 0);
  const count = mapped.reduce((sum, step) => sum + step.instances.count!, 0);
  return `${text}, ${items} of ${count} items`;
}

/** The letter a status or prediction shows: S survey, U user, M marker. */
export function tierLetter(badge: StepBadge): 'S' | 'U' | 'M' | null {
  const status = badge.actual && badge.actual !== 'queued' && badge.actual !== 'running' ? badge.actual : null;
  if (status === 'hit-survey-cache') return 'S';
  if (status === 'hit-user-cache') return 'U';
  if (status === 'marker') return 'M';
  if (status) return null;
  if (badge.predicted === 'survey') return 'S';
  if (badge.predicted === 'user') return 'U';
  if (badge.predicted === 'marker') return 'M';
  return null;
}
