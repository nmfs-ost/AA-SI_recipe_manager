/**
 * Progress lines for the run log, worded like the CLI's: "[3/9] seed ... start"
 * and "[3/9] seed ... computed (1.20s)".
 *
 * Pure. The server's tail.log_entries writes the same text for runs the
 * client does not hold; test/fixtures/progress.expected.json keeps the two
 * in step.
 */
import { plural } from '../text';
import type {
  ChainStartedData,
  InstanceCounts,
  InstanceFinishedData,
  MemberForecast,
  RunEvent,
  StepFinishedData,
} from './events';
import {
  CHAIN_NOT_NEEDED,
  LOADED_ANY,
  LOADED_SURVEY,
  LOADED_USER,
  NO_DATA,
  NOT_NEEDED,
  SKIPPED_CACHED,
} from './wording';

/** The Logs pane stream of progress lines. */
export const PROGRESS_STREAM = 'progress';

const FINISHED_LABEL: Record<string, string> = {
  computed: 'computed',
  'hit-user-cache': LOADED_USER,
  'hit-survey-cache': LOADED_SURVEY,
  marker: 'already done',
  skipped: SKIPPED_CACHED,
  pruned: SKIPPED_CACHED,
  untargeted: NOT_NEEDED,
};

/** Dispositions whose time is worth showing. */
const TIMED: ReadonlySet<string> = new Set(['computed', 'hit-user-cache', 'hit-survey-cache', 'marker']);

type Data = Record<string, unknown>;

function seconds(value: number): string {
  return `${value.toFixed(2)}s`;
}

/**
 * The spread of a mapped step's instance times: "sum 6.00s, avg 2.00s, min 1.00s, max 3.00s".
 * With idle instances, which took no time, only the sum and the max.
 */
function spread(times: number[], idle = false): string {
  const sum = times.reduce((total, time) => total + time, 0);
  if (idle) return `sum ${seconds(sum)}, max ${seconds(Math.max(...times))}`;
  return (
    `sum ${seconds(sum)}, avg ${seconds(sum / times.length)}, ` +
    `min ${seconds(Math.min(...times))}, max ${seconds(Math.max(...times))}`
  );
}

/** A step's time, with the spread when it fanned out; the CLI's _format_step_time. */
export function formatStepTime(elapsed: number, instanceSeconds: number[] = []): string {
  if (instanceSeconds.length < 2) return seconds(elapsed);
  return `${instanceSeconds.length} instances: ${spread(instanceSeconds)}`;
}

function prefix(data: Data): string {
  return `[${String(data.index ?? '?')}/${String(data.total ?? '?')}] ${String(data.step ?? '?')} ...`;
}

function runStarted(data: Data): string {
  const targets = ((data.targets as string[] | undefined) ?? []).join(', ');
  const parts = [data.only ? `only ${targets}` : targets ? `to ${targets}` : 'all'];
  if (data.force) parts.push('force');
  const forced = (data.force_steps as string[] | undefined) ?? [];
  if (forced.length) parts.push(`force ${forced.join(', ')}`);
  if (typeof data.step_count === 'number') parts.push(plural(data.step_count, 'step'));
  return `run ... start (${parts.join(', ')})`;
}

/** Name some of a chain's steps, with a range for more than three in a row. */
function stepNames(steps: string[], chain: string[]): string {
  const runs: string[][] = [];
  let previous = -2;
  for (const step of steps) {
    const position = chain.indexOf(step);
    if (position === previous + 1) runs[runs.length - 1].push(step);
    else runs.push([step]);
    previous = position;
  }
  return runs
    .map((run) => (run.length > 3 ? `${run[0]} to ${run[run.length - 1]} (${run.length} steps)` : run.join(', ')))
    .join(', ');
}

/** "6 of 3322 files have data in the window; 3316 skipped". */
export function windowText(kept: number, total: number, unit: string): string {
  const skipped = total > kept ? `; ${total - kept} skipped` : '';
  return `${kept} of ${plural(total, unit)} ${kept === 1 ? 'has' : 'have'} data in the window${skipped}`;
}

/** "cached in survey, 6 of 6 files": how many of the files a step is needed for have a saved result. */
export function cachedText(counts: MemberForecast, unit: string): string {
  const tier = counts.tier ? ` in ${counts.tier}` : '';
  return `cached${tier}, ${counts.cached} of ${plural(counts.compute + counts.cached, unit)}`;
}

/**
 * What a mapped chain will do, a line for each part: the time window's effect,
 * the steps not needed, those cached, and those with files to compute. The
 * same text as chain_lines in aa_recipe_manager/events.py.
 */
export function chainLines(data: ChainStartedData): string[] {
  const { chain, unit, members, instances, narrowed_by: narrowed } = data;
  // While the window has files to check, the counts at and after it are upper bounds.
  const boundedFrom = narrowed?.unchecked ? chain.indexOf(narrowed.step) : chain.length;
  const idle = new Map<string, string[]>();
  const cached = new Map<string, string[]>();
  const compute = new Map<string, string[]>();
  const add = (group: Map<string, string[]>, text: string, step: string) =>
    group.set(text, [...(group.get(text) ?? []), step]);
  chain.forEach((step, position) => {
    const counts = members[step];
    if (counts.cached) add(cached, cachedText(counts, unit), step);
    if (counts.compute) {
      const bound = position >= boundedFrom ? 'up to ' : '';
      add(compute, `${bound}${plural(counts.compute, unit)} to compute`, step);
    }
    if (!counts.cached && !counts.compute) add(idle, CHAIN_NOT_NEEDED, step);
  });
  const lines = [idle, cached, compute].flatMap((group) =>
    [...group].map(([text, steps]) => `${stepNames(steps, chain)}: ${text}`),
  );
  if (!narrowed) return lines;
  const { step, empty, unchecked } = narrowed;
  if (!unchecked) return [`${step}: ${windowText(instances - empty, instances, unit)}`, ...lines];
  const files = `${unchecked < instances ? `${unchecked} of ` : ''}${plural(instances, unit)}`;
  return [`${step}: checking ${files} for data in the window${empty ? `; ${empty} skipped` : ''}`, ...lines];
}

/**
 * "file a.raw ... done (2.00s), 1 of 6", or null for a file without work and
 * for an event recorded before these fields existed. The same text as
 * instance_line in aa_recipe_manager/events.py.
 */
export function instanceLine(data: InstanceFinishedData): string | null {
  const { progress, work, unit, label, instance } = data;
  if (!work || !progress) return null;
  const count = progress.unchecked ? `${progress.work_done} so far` : `${progress.work_done} of ${progress.work}`;
  return `${unit} ${label || Number(instance) + 1} ... done (${seconds(data.seconds ?? 0)}), ${count}`;
}

function stepStarted(data: Data): string | null {
  if (data.summarized) return null;
  const instances = data.instances;
  return `${prefix(data)} start${typeof instances === 'number' ? ` (${plural(instances, 'instance')})` : ''}`;
}

/**
 * A mapped step's final counts with the instances that hold no data taken out
 * of the computed and the loaded.
 */
export function dataCounts(counts: InstanceCounts): { computed: number; loaded: number; empty: number } {
  const { empty_computed: emptyComputed = 0, empty_cached: emptyCached = 0 } = counts;
  return {
    computed: counts.computed - emptyComputed,
    loaded: counts.cached - emptyCached,
    empty: emptyComputed + emptyCached,
  };
}

function stepFinished(data: Data): string | null {
  if (data.summarized) return null;
  const disposition = String(data.disposition ?? '');
  let label = FINISHED_LABEL[disposition] ?? disposition;
  const parts: string[] = [];
  const instances = data.instances as StepFinishedData['instances'];
  const times = (data.instance_seconds as number[] | undefined) ?? [];
  const elapsed = typeof data.seconds === 'number' ? data.seconds : null;
  let idle = false;
  if (instances) {
    const { computed, loaded, empty } = dataCounts(instances);
    const counts = [
      computed && `${computed} computed`,
      loaded && `${loaded} loaded`,
      empty && `${empty} empty`,
      instances.skipped && `${instances.skipped} skipped`,
    ].filter(Boolean);
    const many = plural(instances.count, 'instance');
    parts.push(counts.length ? `${many}: ${counts.join(', ')}` : many);
    if (empty && !computed && !loaded) label = NO_DATA;
    else if (empty && !computed && disposition === 'computed') label = LOADED_ANY;
    // Events recorded before the empty counts keep the full spread.
    idle = instances.empty_computed !== undefined && empty + instances.skipped > 0;
  }
  if (TIMED.has(disposition) && elapsed !== null) {
    parts.push(instances && times.length >= 2 ? spread(times, idle) : formatStepTime(elapsed, times));
  }
  return `${prefix(data)} ${label}${parts.length ? ` (${parts.join('; ')})` : ''}`;
}

function stepFailed(data: Data): string {
  const elapsed = typeof data.seconds === 'number' ? ` (${formatStepTime(data.seconds)})` : '';
  return `${prefix(data)} failed${elapsed}`;
}

function runFinished(data: Data): string {
  const elapsed = typeof data.seconds === 'number' ? ` (${seconds(data.seconds)})` : '';
  const message = data.message ? `: ${String(data.message)}` : '';
  return `run ... ${String(data.status || 'finished')}${elapsed}${message}`;
}

/** The progress text of an event, or null for events without one. A chain's summary has several lines. */
export function progressText(event: Pick<RunEvent, 'kind' | 'data'>): string | null {
  const data = event.data ?? {};
  switch (event.kind) {
    case 'run_started':
      return runStarted(data);
    case 'chain_started':
      return chainLines(data as unknown as ChainStartedData).join('\n');
    case 'instance_finished':
      return instanceLine(data as unknown as InstanceFinishedData);
    case 'step_started':
      return stepStarted(data);
    case 'step_finished':
      return stepFinished(data);
    case 'step_failed':
      return stepFailed(data);
    case 'run_finished':
      return runFinished(data);
    default:
      return null;
  }
}
