/** Run events as the server streams them (aa_recipe_manager.events, one JSON line each). */

export type RunEventKind =
  | 'run_started'
  | 'plan'
  | 'chain_started'
  | 'step_started'
  | 'instance_finished'
  | 'step_finished'
  | 'step_failed'
  | 'log'
  | 'warning'
  | 'run_finished';

/** Planned dispositions of the plan event. */
export type PlannedKind = 'compute' | 'load' | 'marker' | 'pruned' | 'untargeted';

export interface RunStartedData {
  recipe: string;
  version: string | null;
  recipe_path: string | null;
  mode: string;
  targets: string[];
  only: boolean;
  force: boolean;
  force_steps: string[];
  executor: string;
  step_count: number;
  total_steps: number;
  tiers: Record<string, string>;
  write_tier: string | null;
  outputs_dir: string | null;
  cache_dir: string | null;
}

export interface PlanData {
  steps: Record<string, { hash: string | null; planned: PlannedKind | string; tier: string | null }>;
  blockers: string[];
}

/** How many of a chain's instances a member is expected to compute, load, leave empty or skip. */
export interface MemberForecast {
  compute: number;
  cached: number;
  empty: number;
  skipped: number;
  /** The tier the cached ones are read from, or null when both serve the step. */
  tier: string | null;
}

/** What a mapped or swept chain will do, sent just before its members start. */
export interface ChainStartedData {
  /** The chain's name in events. A pruned head is not in `chain`. */
  step: string;
  chain: string[];
  instances: number;
  unit: 'file' | 'item';
  /** Instances with something to compute. */
  work: number;
  /** The step whose time window leaves instances out, how many it does, and how many it has yet to check. */
  narrowed_by: { step: string; empty: number; unchecked: number } | null;
  members: Record<string, MemberForecast>;
}

/** A chain's tally so far, as totals. */
export interface ChainProgress {
  done: number;
  work_done: number;
  work: number;
  unchecked: number;
  /** Instances the time window kept, or null without one. */
  with_data: number | null;
  eta_seconds: number | null;
}

export interface StepStartedData {
  step: string;
  index: number;
  total: number;
  instances: number | null;
  chain: string[] | null;
  /** The chain_started event has said what the step will do. */
  summarized?: boolean;
}

export interface InstanceFinishedData {
  /** The chain's name, as in its chain_started event. */
  step: string;
  /** Member step id to its disposition for this instance. */
  members: Record<string, string>;
  instance: unknown;
  count: number | null;
  seconds: number | null;
  /** The rest is absent from runs recorded before 2026-12-08. */
  unit?: 'file' | 'item';
  label?: string | null;
  /** Something was computed, not only loaded, skipped or found empty. */
  work?: boolean;
  /** The members with no data for this instance. */
  empty?: string[];
  progress?: ChainProgress;
}

export interface InstanceCounts {
  count: number;
  computed: number;
  cached: number;
  skipped: number;
  /** How many of `computed`, and of `cached`, hold no data. */
  empty_computed?: number;
  empty_cached?: number;
}

export interface StepFinishedData {
  step: string;
  disposition: string;
  tier: string | null;
  seconds: number | null;
  save_seconds: number | null;
  artifacts: Record<string, unknown>;
  hash: string | null;
  index: number;
  total: number;
  instances: InstanceCounts | null;
  instance_seconds: number[];
  /** The step computed nothing, as chain_started said. */
  summarized?: boolean;
}

export interface StepFailedData {
  step: string;
  index: number;
  total: number;
  seconds: number | null;
  error_type: string | null;
  message: string | null;
  traceback: string | null;
  chain: string[] | null;
  instance: unknown;
  item: unknown;
  /** The failed instance's chain and label, as in log events. */
  head?: string | null;
  label?: string | null;
}

export interface LogData {
  step: string | null;
  stream: string;
  text: string;
  buffered: boolean;
  instance: unknown;
  chain?: string | null;
  label?: string | null;
}

export interface WarningData {
  step: string | null;
  message: string;
}

export type FinishedStatus = 'completed' | 'failed' | 'cancelled' | 'interrupted';

export interface RunFinishedData {
  status: FinishedStatus;
  seconds: number | null;
  manifest: string | null;
  executed: string[];
  skipped: string[];
  pruned: string[];
  untargeted: string[];
  error_type: string | null;
  message: string | null;
  /** Written by the server for a run process that ended without one. */
  synthetic?: boolean;
}

export interface RunEvent {
  seq: number;
  time: number;
  /** One of RunEventKind; the reducer ignores kinds it does not know. */
  kind: string;
  run_id: string | null;
  data: Record<string, unknown>;
}

/** Parse one event, as sent in an SSE data field or a JSON line. */
export function parseRunEvent(text: string): RunEvent {
  const event = JSON.parse(text) as RunEvent;
  if (typeof event.seq !== 'number' || typeof event.kind !== 'string') {
    throw new Error(`Not a run event: ${text.slice(0, 80)}`);
  }
  return { ...event, data: event.data ?? {} };
}

/** Parse a JSON lines file of events, skipping blank lines. */
export function parseRunEvents(text: string): RunEvent[] {
  return text
    .split('\n')
    .filter((line) => line.trim())
    .map(parseRunEvent);
}
