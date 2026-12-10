/**
 * Fold a run's events into a status per step.
 *
 * Pure. Events may arrive twice (a replay after a reconnect) or out of order;
 * a seq already seen is ignored, and a step that has finished never goes
 * back to running.
 */
import type { LogEntry } from '../api/models';
import type {
  ChainProgress,
  ChainStartedData,
  FinishedStatus,
  InstanceFinishedData,
  LogData,
  PlanData,
  RunEvent,
  RunFinishedData,
  RunStartedData,
  StepFailedData,
  StepFinishedData,
  StepStartedData,
  WarningData,
} from './events';
import { cachedText, dataCounts, PROGRESS_STREAM, progressText } from './progress';
import { CHAIN_NOT_NEEDED, LOADED_ANY, NO_DATA } from './wording';

export type StepStatus =
  | 'queued'
  | 'running'
  | 'computed'
  | 'hit-user-cache'
  | 'hit-survey-cache'
  | 'marker'
  | 'skipped'
  | 'pruned'
  | 'untargeted'
  | 'failed'
  | 'stopped'
  | 'not-run';

export type Tier = 'user' | 'survey';

export interface InstanceProgress {
  count: number | null;
  done: number;
  computed: number;
  cached: number;
  skipped: number;
  /** How many of `computed` hold no data; absent for none. */
  emptyComputed?: number;
}

/** How far the files of a mapped chain are, for its members with something to compute. */
export interface StepWork {
  done: number;
  total: number;
  unit: string;
  /** The time window has files to check, so `done` of `total` counts the files gone through. */
  checking: boolean;
}

/** Why a mapped step has nothing to compute, and how the client words it: "cached in survey, 6 of 6 files". */
export interface Settled {
  kind: 'not-needed' | 'cached' | 'no-data';
  text: string;
}

/** A mapped or swept chain of a run. */
export interface ChainRunState {
  started: ChainStartedData | null;
  /** The tally of the last instance finished. */
  progress: ChainProgress | null;
  /** The instances finished, by index. */
  finished: ReadonlySet<unknown>;
}

export interface StepRunState {
  status: StepStatus;
  tier: Tier | null;
  hash: string | null;
  planned: 'compute' | 'load' | 'marker' | 'pruned' | 'untargeted' | null;
  index: number;
  total: number;
  instances: InstanceProgress;
  seconds: number | null;
  error: StepFailedData | null;
  chain: string[] | null;
  /**
   * Set as the chain of a mapped step with nothing to compute starts; cleared
   * when an instance computes something after all.
   */
  settled?: Settled;
  /** The files done of those with work, for a mapped step with something to compute, until it finishes. */
  work?: StepWork;
  /** What the step's time window left of the chain's files, once known. */
  narrowed?: { kept: number; total: number; unit: string };
}

export type RunStateStatus = 'pending' | 'running' | FinishedStatus;

export interface RunState {
  /** The server's run id. */
  runId: string;
  status: RunStateStatus;
  lastSeq: number;
  seen: Set<number>;
  started: RunStartedData | null;
  steps: Record<string, StepRunState>;
  /** The run's mapped and swept chains by name, in start order. */
  chains: Record<string, ChainRunState>;
  /** Log events, `progress` entries (progress.ts) and a `traceback` entry per failed step. */
  logs: LogEntry[];
  warnings: WarningData[];
  finished: RunFinishedData | null;
  /** When run_finished was written, seconds since 1970 as the server stamps events. */
  finishedAt: number | null;
}

const TERMINAL: ReadonlySet<StepStatus> = new Set([
  'computed',
  'hit-user-cache',
  'hit-survey-cache',
  'marker',
  'skipped',
  'pruned',
  'untargeted',
  'failed',
  'stopped',
  'not-run',
]);

/** Step statuses that come from a step_finished disposition. */
const DISPOSITIONS: ReadonlySet<string> = new Set([
  'computed',
  'hit-user-cache',
  'hit-survey-cache',
  'marker',
  'skipped',
  'pruned',
  'untargeted',
]);

const FINISHED_STATUSES: ReadonlySet<string> = new Set(['completed', 'failed', 'cancelled', 'interrupted']);

export function terminal(status: StepStatus): boolean {
  return TERMINAL.has(status);
}

export function initialRunState(runId: string): RunState {
  return {
    runId,
    status: 'pending',
    lastSeq: 0,
    seen: new Set(),
    started: null,
    steps: {},
    chains: {},
    logs: [],
    warnings: [],
    finished: null,
    finishedAt: null,
  };
}

function blankStep(): StepRunState {
  return {
    status: 'queued',
    tier: null,
    hash: null,
    planned: null,
    index: 0,
    total: 0,
    instances: { count: null, done: 0, computed: 0, cached: 0, skipped: 0 },
    seconds: null,
    error: null,
    chain: null,
  };
}

function asTier(tier: unknown): Tier | null {
  return tier === 'user' || tier === 'survey' ? tier : null;
}

/** How far a chain is, as its members with work show it. */
function chainWork(started: ChainStartedData, progress: ChainProgress | null): StepWork {
  const unit = started.unit;
  const unchecked = progress ? progress.unchecked : (started.narrowed_by?.unchecked ?? 0);
  if (unchecked) return { done: progress?.done ?? 0, total: started.instances, unit, checking: true };
  return { done: progress?.work_done ?? 0, total: progress?.work ?? started.work, unit, checking: false };
}

/** A step the forecast called not needed loaded a result after all. */
function settleLoaded(step: StepRunState): void {
  if (step.settled?.kind === 'not-needed') step.settled = { kind: 'cached', text: LOADED_ANY };
}

/** The log entry fields naming the chain instance an event came from. */
function instanceFields(
  chain: string | null | undefined,
  data: { instance?: unknown; label?: string | null },
): Pick<LogEntry, 'instance' | 'chain' | 'label'> {
  const instance = data.instance ?? null;
  return chain ? { instance, chain, label: data.label } : { instance };
}

/** What a progress entry says about its place in the log: the step, or the chain, file and steps it covers. */
function progressFields(event: RunEvent): Pick<LogEntry, 'step' | 'instance' | 'chain' | 'label' | 'steps'> {
  switch (event.kind) {
    case 'run_started':
    case 'run_finished':
      return { step: null, instance: null };
    case 'chain_started':
      return { step: null, instance: null, steps: (event.data as unknown as ChainStartedData).chain };
    case 'instance_finished': {
      const data = event.data as unknown as InstanceFinishedData;
      const steps = Object.keys(data.members).filter((id) => data.members[id] !== 'skipped');
      return { step: null, steps, ...instanceFields(data.step, data) };
    }
    default:
      return { step: typeof event.data.step === 'string' ? event.data.step : null, instance: null };
  }
}

/**
 * A batch reduction: one copy of the state, edited in place.
 *
 * The steps, logs and warnings are copied only when the batch writes them,
 * so a batch of log events keeps the steps object, and the diagram that
 * reads it does not render again.
 */
class Draft {
  readonly state: RunState;
  private copied = new Set<string>();
  private stepsCopied = false;
  private logsCopied = false;
  private warningsCopied = false;
  private copiedChains = new Map<string, Set<unknown>>();

  constructor(state: RunState) {
    this.state = { ...state, seen: new Set(state.seen) };
  }

  /** The step's state, copied once per batch so earlier states stay unchanged. */
  step(id: string): StepRunState {
    if (!this.stepsCopied) {
      this.state.steps = { ...this.state.steps };
      this.stepsCopied = true;
    }
    const steps = this.state.steps;
    if (!this.copied.has(id)) {
      const existing = steps[id];
      steps[id] = existing ? { ...existing, instances: { ...existing.instances } } : blankStep();
      this.copied.add(id);
    }
    return steps[id];
  }

  /** The chain's state, copied once per batch, and its finished set to add to. */
  private chain(name: string): { chain: ChainRunState; finished: Set<unknown> } {
    let finished = this.copiedChains.get(name);
    if (!finished) {
      const existing = this.state.chains[name] ?? { started: null, progress: null, finished: [] };
      finished = new Set(existing.finished);
      this.state.chains = { ...this.state.chains, [name]: { ...existing, finished } };
      this.copiedChains.set(name, finished);
    }
    return { chain: this.state.chains[name], finished };
  }

  private addLog(entry: LogEntry): void {
    if (!this.logsCopied) {
      this.state.logs = this.state.logs.slice();
      this.logsCopied = true;
    }
    this.state.logs.push(entry);
  }

  private addWarning(warning: WarningData): void {
    if (!this.warningsCopied) {
      this.state.warnings = this.state.warnings.slice();
      this.warningsCopied = true;
    }
    this.state.warnings.push(warning);
  }

  get finished(): boolean {
    return this.state.finished !== null;
  }

  apply(event: RunEvent): void {
    const state = this.state;
    if (state.seen.has(event.seq)) return;
    state.seen.add(event.seq);
    state.lastSeq = Math.max(state.lastSeq, event.seq);
    const progress = progressText(event);
    if (progress !== null) {
      this.addLog({
        seq: event.seq,
        time: event.time,
        stream: PROGRESS_STREAM,
        text: progress,
        buffered: false,
        ...progressFields(event),
      });
    }
    switch (event.kind) {
      case 'run_started':
        state.started = event.data as unknown as RunStartedData;
        if (!this.finished) state.status = 'running';
        break;
      case 'plan':
        this.plan(event.data as unknown as PlanData);
        break;
      case 'chain_started':
        this.chainStarted(event.data as unknown as ChainStartedData);
        break;
      case 'step_started':
        this.stepStarted(event.data as unknown as StepStartedData);
        break;
      case 'instance_finished':
        this.instanceFinished(event.data as unknown as InstanceFinishedData);
        break;
      case 'step_finished':
        this.stepFinished(event.data as unknown as StepFinishedData);
        break;
      case 'step_failed':
        this.stepFailed(event, event.data as unknown as StepFailedData);
        break;
      case 'log': {
        const data = event.data as unknown as LogData;
        this.addLog({
          seq: event.seq,
          time: event.time,
          step: data.step ?? null,
          stream: data.stream,
          text: data.text,
          buffered: Boolean(data.buffered),
          ...instanceFields(data.chain, data),
        });
        break;
      }
      case 'warning':
        this.addWarning(event.data as unknown as WarningData);
        break;
      case 'run_finished':
        state.finishedAt = event.time;
        this.runFinished(event.data as unknown as RunFinishedData);
        break;
    }
  }

  private plan(data: PlanData): void {
    for (const [id, entry] of Object.entries(data.steps ?? {})) {
      const step = this.step(id);
      const planned = entry.planned;
      step.planned =
        planned === 'compute' || planned === 'load' || planned === 'marker' || planned === 'pruned' ||
        planned === 'untargeted'
          ? planned
          : null;
      step.hash = step.hash ?? entry.hash ?? null;
      step.tier = step.tier ?? asTier(entry.tier);
      if (step.status !== 'queued') continue;
      if (planned === 'pruned' || planned === 'untargeted') step.status = planned;
      else if (this.finished) step.status = 'not-run';
    }
  }

  private chainStarted(data: ChainStartedData): void {
    const { chain } = this.chain(data.step);
    chain.started = data;
    const work = chainWork(data, chain.progress);
    for (const id of data.chain) {
      const step = this.step(id);
      if (terminal(step.status)) continue;
      const counts = data.members[id];
      if (counts.compute) step.work = work;
      else if (counts.cached) step.settled = { kind: 'cached', text: cachedText(counts, data.unit) };
      else step.settled = { kind: 'not-needed', text: CHAIN_NOT_NEEDED };
    }
    this.narrow(chain);
  }

  /** Give the step with the time window what it left: the forecast, then the count once every file is done. */
  private narrow({ started, progress }: ChainRunState): void {
    const narrowed = started?.narrowed_by;
    if (!started || !narrowed) return;
    const total = started.instances;
    const known = narrowed.unchecked ? null : total - narrowed.empty;
    const kept = progress?.done === total ? (progress.with_data ?? known) : known;
    if (kept !== null) this.step(narrowed.step).narrowed = { kept, total, unit: started.unit };
  }

  private stepStarted(data: StepStartedData): void {
    const step = this.step(data.step);
    if (!terminal(step.status)) step.status = this.finished ? 'stopped' : 'running';
    step.index = data.index;
    step.total = data.total;
    if (data.instances !== null && data.instances !== undefined) step.instances.count = data.instances;
    if (data.chain) step.chain = data.chain;
  }

  private instanceFinished(data: InstanceFinishedData): void {
    for (const [id, disposition] of Object.entries(data.members ?? {})) {
      const step = this.step(id);
      const counts = step.instances;
      counts.done += 1;
      const empty = data.empty?.includes(id) ?? false;
      if (disposition === 'computed') {
        counts.computed += 1;
        if (empty) counts.emptyComputed = (counts.emptyComputed ?? 0) + 1;
        // The forecast was wrong: an entry it counted on could not be read.
        else step.settled = undefined;
      }
      // Core reports an instance cache hit as "hit"; accept the step form ("hit-user-cache") too.
      else if (disposition === 'hit' || disposition.startsWith('hit-')) {
        counts.cached += 1;
        if (!empty) settleLoaded(step);
      }
      else if (disposition === 'skipped') counts.skipped += 1;
      if (counts.count === null && typeof data.count === 'number') counts.count = data.count;
    }
    if (!data.progress) return;
    const { chain, finished } = this.chain(data.step);
    finished.add(data.instance);
    if (data.progress.done < (chain.progress?.done ?? 0)) return;
    chain.progress = data.progress;
    if (!chain.started) return;
    const work = chainWork(chain.started, chain.progress);
    for (const id of chain.started.chain) {
      const step = this.step(id);
      if (!step.settled && !terminal(step.status)) step.work = work;
    }
    this.narrow(chain);
  }

  private stepFinished(data: StepFinishedData): void {
    const step = this.step(data.step);
    step.status = DISPOSITIONS.has(data.disposition) ? (data.disposition as StepStatus) : 'computed';
    step.tier = asTier(data.tier) ?? step.tier;
    step.hash = data.hash ?? step.hash;
    step.seconds = data.seconds ?? null;
    step.index = data.index;
    step.total = data.total;
    step.work = undefined;
    if (data.instances) {
      const { count, computed, cached, skipped } = data.instances;
      const counts = step.instances;
      counts.count = count;
      counts.computed = computed;
      counts.cached = cached;
      counts.skipped = skipped;
      counts.done = Math.max(counts.done, computed + cached + skipped);
      counts.emptyComputed = data.instances.empty_computed || undefined;
      this.settle(step, data);
    }
  }

  /** A mapped step's own final counts correct what its chain's forecast said. */
  private settle(step: StepRunState, data: StepFinishedData): void {
    const { computed, loaded, empty } = dataCounts(data.instances!);
    if (computed) step.settled = undefined;
    else if (loaded) settleLoaded(step);
    else if (empty && !data.summarized) step.settled = { kind: 'no-data', text: NO_DATA };
  }

  private stepFailed(event: RunEvent, data: StepFailedData): void {
    const step = this.step(data.step);
    step.status = 'failed';
    step.settled = undefined;
    step.error = data;
    step.seconds = data.seconds ?? null;
    if (data.chain) step.chain = data.chain;
    for (const id of data.chain ?? []) {
      if (id !== data.step && this.state.steps[id]?.status === 'running') this.step(id).status = 'stopped';
    }
    this.addLog({
      seq: event.seq,
      time: event.time,
      step: data.step,
      stream: 'traceback',
      text: data.traceback || [data.error_type, data.message].filter(Boolean).join(': '),
      buffered: false,
      ...instanceFields(data.head, data),
    });
  }

  private runFinished(data: RunFinishedData): void {
    const state = this.state;
    state.finished = data;
    state.status = FINISHED_STATUSES.has(data.status) ? data.status : 'failed';
    for (const [id, step] of Object.entries(state.steps)) {
      if (step.status === 'running') this.step(id).status = 'stopped';
      else if (step.status === 'queued') this.step(id).status = 'not-run';
    }
  }
}

/** Fold a batch of events into a run state; the input state is not changed. */
export function reduceEvents(state: RunState, events: RunEvent[]): RunState {
  if (events.every((event) => state.seen.has(event.seq))) return state;
  const draft = new Draft(state);
  for (const event of events) draft.apply(event);
  return draft.state;
}

/** Fold one event into a run state; a seq already seen returns the state unchanged. */
export function reduceEvent(state: RunState, event: RunEvent): RunState {
  return reduceEvents(state, [event]);
}

/** The steps a run plans to do (compute, load or marker), and how many of them are done. */
export function runProgress(state: RunState): { done: number; total: number } {
  let done = 0;
  let total = 0;
  for (const step of Object.values(state.steps)) {
    if (step.planned === 'pruned' || step.planned === 'untargeted') continue;
    if (step.status === 'pruned' || step.status === 'untargeted') continue;
    total += 1;
    if (terminal(step.status)) done += 1;
  }
  return { done, total };
}

/** Steps that failed in a run, in the order they failed. */
export function failedSteps(state: RunState): StepFailedData[] {
  return Object.values(state.steps)
    .filter((step) => step.status === 'failed' && step.error)
    .map((step) => step.error!)
    .sort((a, b) => a.index - b.index);
}
