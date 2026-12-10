import { describe, expect, it } from 'vitest';
import { findInclude, type Graph } from '../src/api/graph';
import type { Preview, StepPreview } from '../src/api/models';
import { buildView } from '../src/diagram/buildView';
import { layoutKey } from '../src/diagram/useLayout';
import {
  holdingTiers,
  includeProgress,
  includeSummary,
  notNeeded,
  partlyHeld,
  doneInRun,
  predictedOf,
  runMarks,
  runningNow,
  savedOnDisk,
  settledInRun,
  settledText,
  skippedCached,
  statusText,
  stepBadges,
  surveyBackedSteps,
  tierLetter,
  type StepBadge,
} from '../src/runs/badges';
import { parseRunEvents, type RunEvent, type RunStartedData } from '../src/runs/events';
import { initialRunState, reduceEvents, type StepRunState, type StepStatus } from '../src/runs/reducer';
import { NOT_NEEDED, SKIPPED_CACHED } from '../src/runs/wording';
import cachedText from './fixtures/cached.events.jsonl?raw';
import uc1Json from './fixtures/uc1.graph.json';
import chainsText from './fixtures/chains.events.jsonl?raw';
import unindexedText from './fixtures/unindexed.events.jsonl?raw';
import windowedText from './fixtures/windowed.events.jsonl?raw';
import { withSubGraph } from './helpers';

const CHAIN = 'inc:sub/chain.yaml';

function step(id: string, overrides: Partial<StepPreview> = {}): StepPreview {
  return {
    step_id: id,
    step_hash: `hash-${id}`,
    held_by: [],
    planned: 'compute',
    tier: null,
    checkpoint: 'memory-only',
    pinned: false,
    recipe_checkpoint: null,
    fanned_out: false,
    instances: null,
    instances_held: {},
    instances_empty: 0,
    instances_held_data: {},
    note: null,
    ...overrides,
  };
}

/** seed in both tiers, the chain from the survey tier, total to compute as a pinned target. */
const PREVIEW: Preview = {
  recipe: 'client_with_sub',
  version: '1.0',
  mode: 'to',
  targets: ['total'],
  force_steps: [],
  tiers: { user: '/u', survey: '/s' },
  write_tier: 'user',
  steps: [
    step('seed', { held_by: ['user', 'survey'], planned: 'load-user', tier: 'user', checkpoint: 'saved' }),
    step('chain_inc', { held_by: ['survey'], planned: 'load-survey', tier: 'survey', checkpoint: 'saved', fanned_out: true }),
    step('leaf_add', { held_by: ['survey'], planned: 'load-survey', tier: 'survey', checkpoint: 'saved', fanned_out: true }),
    step('total', { pinned: true, checkpoint: 'will-save', note: 'a target' }),
  ],
  blockers: [],
  warnings: [],
};

function event(seq: number, kind: string, data: Record<string, unknown>): RunEvent {
  return { seq, time: seq, kind, run_id: 'core', data };
}

/** A finished run: seed computed with an older hash, total computed, and the chain loaded. */
function finishedRun() {
  return reduceEvents(initialRunState('r1'), [
    event(1, 'run_started', { recipe: 'client_with_sub' }),
    event(2, 'step_finished', { step: 'seed', disposition: 'computed', tier: null, hash: 'old-seed', index: 1, total: 4 }),
    event(3, 'step_finished', {
      step: 'chain_inc',
      disposition: 'hit-survey-cache',
      tier: 'survey',
      hash: 'hash-chain_inc',
      index: 2,
      total: 4,
      instances: { count: 3, computed: 0, cached: 3, skipped: 0 },
    }),
    event(4, 'step_finished', { step: 'total', disposition: 'computed', tier: 'user', hash: 'hash-total', index: 4, total: 4 }),
    event(5, 'run_finished', { status: 'completed', executed: ['seed', 'total'], skipped: [], pruned: [], untargeted: [] }),
  ]);
}

describe('predictedOf', () => {
  it('maps the preview and plan vocabularies to the same marks', () => {
    expect(predictedOf('load-survey', 'survey')).toBe('survey');
    expect(predictedOf('load', 'survey')).toBe('survey');
    expect(predictedOf('load-user', 'user')).toBe('user');
    expect(predictedOf('load', 'user')).toBe('user');
    expect(predictedOf('compute', null)).toBe('compute');
    expect(predictedOf('marker', 'user')).toBe('marker');
    expect(predictedOf('pruned', null)).toBe('pruned');
    expect(predictedOf('untargeted', null)).toBe('untargeted');
    expect(predictedOf('unknown', null)).toBe('unknown');
    expect(predictedOf('something new', null)).toBe('unknown');
  });
});

describe('stepBadges', () => {
  it('outlines from the preview before any run', () => {
    const badges = stepBadges(withSubGraph, PREVIEW, null);
    expect(badges.seed).toMatchObject({ predicted: 'user', actual: null, saved: 'U', willSave: false });
    expect(badges.chain_inc).toMatchObject({ predicted: 'survey', saved: 'S', surveyBacked: true });
    expect(badges.total).toMatchObject({ predicted: 'compute', saved: null, willSave: true, note: 'a target' });
    expect(badges.seed.surveyBacked).toBe(true);
    expect(badges.total.surveyBacked).toBe(false);
    expect(Object.values(badges).every((badge) => !badge.checkpointed)).toBe(true);
  });

  it('fills from a finished run and marks a result with another hash stale', () => {
    const badges = stepBadges(withSubGraph, PREVIEW, runMarks(finishedRun()));
    expect(badges.seed).toMatchObject({ predicted: 'user', actual: 'computed', stale: true });
    expect(badges.chain_inc).toMatchObject({ actual: 'hit-survey-cache', stale: false, progress: null });
    expect(badges.total).toMatchObject({ actual: 'computed', stale: false });
    expect(badges.leaf_add.actual).toBeNull();
  });

  it('outlines from the run plan while the run is going', () => {
    const live = reduceEvents(initialRunState('r2'), [
      event(1, 'plan', {
        steps: {
          seed: { hash: 'hash-seed', planned: 'load', tier: 'user' },
          total: { hash: 'hash-total', planned: 'untargeted', tier: null },
        },
        blockers: [],
      }),
      event(2, 'step_started', { step: 'seed', index: 1, total: 1, instances: null, chain: null }),
    ]);
    const badges = stepBadges(withSubGraph, PREVIEW, runMarks(live));
    expect(badges.seed).toMatchObject({ predicted: 'user', actual: 'running' });
    expect(badges.total).toMatchObject({ predicted: 'untargeted', actual: 'untargeted' });
    expect(badges.chain_inc.predicted).toBe('survey');
  });

  it('marks the steps the run going will get to and has not started', () => {
    const plan = event(1, 'plan', {
      steps: {
        seed: { hash: 'hash-seed', planned: 'load', tier: 'user' },
        chain_inc: { hash: 'hash-chain_inc', planned: 'compute', tier: null },
        leaf_add: { hash: 'hash-leaf_add', planned: 'pruned', tier: null },
        total: { hash: 'hash-total', planned: 'compute', tier: null },
      },
      blockers: [],
    });
    const started = event(2, 'step_started', { step: 'seed', index: 1, total: 3, instances: null, chain: null });
    const waiting = (events: RunEvent[]) =>
      Object.entries(stepBadges(withSubGraph, PREVIEW, runMarks(reduceEvents(initialRunState('r'), events))))
        .filter(([, badge]) => badge.waiting)
        .map(([id]) => id);

    // Nothing waits before the plan names the steps.
    expect(waiting([event(1, 'run_started', { recipe: 'client_with_sub' })])).toEqual([]);
    // A loaded step waits too; a step the run leaves out does not.
    expect(waiting([plan])).toEqual(['seed', 'chain_inc', 'total']);
    expect(waiting([plan, started])).toEqual(['chain_inc', 'total']);
    const done = event(3, 'step_finished', { step: 'seed', disposition: 'hit-user-cache', tier: 'user', hash: 'hash-seed', index: 1, total: 3 });
    expect(waiting([plan, started, done])).toEqual(['chain_inc', 'total']);
    const end = event(4, 'run_finished', { status: 'cancelled', executed: ['seed'], skipped: [], pruned: [], untargeted: [] });
    expect(waiting([plan, started, done, end])).toEqual([]);
  });

  it('marks the steps the recipe checkpoints', () => {
    const graph = structuredClone(withSubGraph);
    const total = graph.nodes.find((node) => node.id === 'total');
    if (total?.kind === 'step') total.checkpoint = 'always';
    expect(stepBadges(graph, null, null).total).toMatchObject({ checkpointed: true, predicted: null });
  });

  it('gives the S, U and M letters, the actual status first', () => {
    const badges = stepBadges(withSubGraph, PREVIEW, runMarks(finishedRun()));
    expect(tierLetter(badges.chain_inc)).toBe('S');
    expect(tierLetter(badges.seed)).toBeNull();
    expect(tierLetter(stepBadges(withSubGraph, PREVIEW, null).seed)).toBe('U');
    expect(tierLetter({ ...badges.total, actual: 'marker' })).toBe('M');
  });
});

describe('include marks', () => {
  it('counts an include box members by prediction', () => {
    const badges = stepBadges(withSubGraph, PREVIEW, null);
    expect(includeSummary(findInclude(withSubGraph, CHAIN)!, badges)).toBe('2 loaded (survey)');
    const all = { ...findInclude(withSubGraph, CHAIN)!, steps: ['seed', 'chain_inc', 'leaf_add', 'total'] };
    expect(includeSummary(all, badges)).toBe('2 loaded (survey), 1 loaded (user), 1 to compute');
  });

  it('counts skipped, pruned and untargeted members, and is empty before a prediction', () => {
    const outside: Preview = {
      ...PREVIEW,
      steps: [
        step('chain_inc', { planned: 'skipped', fanned_out: true }),
        step('leaf_add', { planned: 'untargeted' }),
      ],
    };
    const chain = findInclude(withSubGraph, CHAIN)!;
    expect(includeSummary(chain, stepBadges(withSubGraph, outside, null))).toBe('1 skipped: cached, 1 not needed');
    expect(includeSummary(chain, stepBadges(withSubGraph, null, null))).toBe('');
    const unknown: Preview = { ...PREVIEW, steps: [step('chain_inc', { planned: 'unknown' }), step('leaf_add', { planned: 'pruned' })] };
    expect(includeSummary(chain, stepBadges(withSubGraph, unknown, null))).toBe('1 skipped: cached, 1 not yet known');
    const cached: Preview = { ...PREVIEW, steps: [step('chain_inc', { planned: 'skipped' }), step('leaf_add', { planned: 'pruned' })] };
    expect(includeSummary(chain, stepBadges(withSubGraph, cached, null))).toBe('2 skipped: cached');
    const mixed: Preview = { ...PREVIEW, steps: [step('chain_inc', { planned: 'compute' }), step('leaf_add', { planned: 'pruned' })] };
    expect(includeSummary(chain, stepBadges(withSubGraph, mixed, null))).toBe('1 to compute, 1 skipped: cached');

    const options = { drill: [], connected: false, selected: null, expandedSteps: new Set<string>(), expandedBoxes: new Set<string>() };
    const box = (preview: Preview | null) =>
      buildView(withSubGraph, { ...options, badges: stepBadges(withSubGraph, preview, null) }).nodes.find(
        (node) => node.id === CHAIN,
      );
    const outsideBox = box(outside);
    expect(outsideBox?.kind === 'include' && outsideBox.data.summary).toBe('1 skipped: cached, 1 not needed');
    const bareBox = box(null);
    expect(bareBox?.kind === 'include' && bareBox.data.summary).toBeNull();
  });

  it('lists the survey backed steps', () => {
    expect([...surveyBackedSteps(PREVIEW)].sort()).toEqual(['chain_inc', 'leaf_add', 'seed']);
    expect(surveyBackedSteps(null).size).toBe(0);
  });

  it('reaches the view through buildView without changing the layout key', () => {
    const options = {
      drill: [],
      connected: false,
      selected: null,
      expandedSteps: new Set<string>(),
      expandedBoxes: new Set<string>(),
    };
    const plain = buildView(withSubGraph, options);
    const marked = buildView(withSubGraph, { ...options, badges: stepBadges(withSubGraph, PREVIEW, runMarks(finishedRun())) });
    expect(layoutKey(marked, 'RIGHT')).toBe(layoutKey(plain, 'RIGHT'));
    const seed = marked.nodes.find((node) => node.id === 'seed');
    expect(seed?.kind === 'step' && seed.data.badge?.actual).toBe('computed');
    const box = marked.nodes.find((node) => node.id === CHAIN);
    expect(box?.kind === 'include' && box.data).toMatchObject({ summary: '2 loaded (survey)', surveyBacked: true, status: null });
    const bare = plain.nodes.find((node) => node.id === CHAIN);
    expect(bare?.kind === 'include' && bare.data).toMatchObject({ summary: null, surveyBacked: false });
  });
});

describe('outlines while a run goes', () => {
  const uc1Graph = uc1Json as unknown as Graph;
  // The user's run to dive_file_mvbs: every file's MVBS was cached, so the chain up to it was skipped.
  const cached = parseRunEvents(cachedText);
  const CHAIN_STEPS = ['read_raw', 'dive_sv', 'dive_file_mvbs'];
  const started: Preview = {
    ...PREVIEW,
    targets: ['dive_file_mvbs'],
    steps: [
      step('plan_dives', { planned: 'load-user', tier: 'user', held_by: ['user'] }),
      step('query_ncei', { planned: 'load-survey', tier: 'survey', held_by: ['survey'] }),
      step('scan_raw_config', { planned: 'pruned', held_by: ['survey'] }),
      step('build_cal_mapping', { planned: 'load-survey', tier: 'survey', held_by: ['survey'] }),
      step('read_raw', { planned: 'skipped', fanned_out: true, instances: 3 }),
      step('dive_sv', { planned: 'skipped', held_by: ['user'], fanned_out: true, instances: 3 }),
      step('dive_file_mvbs', { planned: 'load-user', tier: 'user', held_by: ['user'], fanned_out: true, instances: 3 }),
    ],
  };
  // The plan event cannot resolve a chain per instance, so it says compute for each member.
  const run = (count: number) => reduceEvents(initialRunState('r1'), cached.slice(0, count));
  const live = cached.length - 1;

  it('keeps the start preview, not the plan, though the plan says compute', () => {
    expect(CHAIN_STEPS.map((id) => run(live).steps[id].planned)).toEqual(['compute', 'compute', 'compute']);
    for (let count = 2; count <= live; count += 1) {
      const badges = stepBadges(uc1Graph, null, runMarks(run(count), started));
      expect(CHAIN_STEPS.map((id) => badges[id].predicted)).toEqual(['skipped', 'skipped', 'user']);
      expect(Object.values(badges).some((badge) => badge.predicted === 'compute')).toBe(false);
    }
    const badges = stepBadges(uc1Graph, null, runMarks(run(live), started));
    expect(badges.read_raw).toMatchObject({ predicted: 'skipped', actual: 'skipped' });
    expect(badges.dive_file_mvbs).toMatchObject({ predicted: 'user', actual: 'hit-user-cache' });
    expect(badges.scan_raw_config.predicted).toBe('pruned');
    expect(skippedCached(badges.dive_sv)).toBe(true);
    expect(skippedCached(badges.dive_file_mvbs)).toBe(false);
    expect(notNeeded(badges.dive_sv)).toBe(false);
    expect(notNeeded({ ...badges.dive_sv, predicted: 'untargeted', actual: null })).toBe(true);
  });

  it('uses the plan for a run without a start preview, as one replayed after a reload', () => {
    const badges = stepBadges(uc1Graph, started, runMarks(run(live)));
    expect(CHAIN_STEPS.map((id) => badges[id].predicted)).toEqual(['compute', 'compute', 'compute']);
    expect(badges.plan_dives.predicted).toBe('user');
  });

  it('outlines a finished run from the current preview', () => {
    const now: Preview = { ...started, steps: started.steps.map((item) => ({ ...item, planned: 'load-user' })) };
    const badges = stepBadges(uc1Graph, now, runMarks(run(cached.length), started));
    expect(CHAIN_STEPS.map((id) => badges[id].predicted)).toEqual(['user', 'user', 'user']);
  });

  it('words pruned and skipped as skipped: cached, untargeted as not needed, and loads by tier', () => {
    expect(statusText('skipped')).toBe(SKIPPED_CACHED);
    expect(statusText('pruned')).toBe(SKIPPED_CACHED);
    expect(statusText('untargeted')).toBe(NOT_NEEDED);
    expect(statusText('load-user')).toBe('loaded from user cache');
    expect(statusText('hit-survey-cache')).toBe('loaded from survey cache');
    expect(statusText('load', 'survey')).toBe('loaded from survey cache');
    expect(statusText('computed')).toBe('computed');
  });
});

describe('savedOnDisk', () => {
  function actual(status: StepStatus, hash = 'hash-x'): StepRunState {
    return { ...BLANK_STEP, status, hash };
  }
  const BLANK_STEP = {
    tier: null,
    planned: null,
    index: 0,
    total: 0,
    instances: { count: null, done: 0, computed: 0, cached: 0, skipped: 0 },
    seconds: null,
    error: null,
    chain: null,
  };
  const ahead = step('x');

  it('counts a result a tier holds for the current hash, with or without a run', () => {
    expect(savedOnDisk(step('x', { held_by: ['user'] }), undefined)).toBe(true);
    expect(savedOnDisk(ahead, undefined)).toBe(false);
  });

  it('counts a cache hit of the current hash, not of an older one', () => {
    expect(savedOnDisk(ahead, actual('hit-user-cache'))).toBe(true);
    expect(savedOnDisk(ahead, actual('hit-survey-cache'))).toBe(true);
    expect(savedOnDisk(ahead, actual('hit-user-cache', 'older'))).toBe(false);
  });

  it('counts a computed result only when the run wrote it', () => {
    expect(savedOnDisk(ahead, actual('computed'))).toBe(false);
    expect(savedOnDisk(ahead, actual('computed'), step('x', { checkpoint: 'memory-only' }))).toBe(false);
    expect(savedOnDisk(ahead, actual('computed'), step('x', { checkpoint: 'will-save' }))).toBe(true);
    expect(savedOnDisk(ahead, actual('computed'), step('x', { pinned: true }))).toBe(true);
    expect(savedOnDisk(ahead, actual('computed'), undefined, true)).toBe(true);
    expect(savedOnDisk(ahead, actual('computed', 'older'), undefined, true)).toBe(false);
    expect(savedOnDisk(undefined, actual('computed'), undefined, true)).toBe(true);
    expect(savedOnDisk(ahead, actual('failed'), undefined, true)).toBe(false);
  });

  it('is each badge onDisk, from the preview the run was started with and its targets', () => {
    const before = stepBadges(withSubGraph, PREVIEW, null);
    expect(before.seed.onDisk).toBe(true);
    expect(before.total.onDisk).toBe(false);
    const run = finishedRun();
    const notHeld = { ...PREVIEW, steps: PREVIEW.steps.map((entry) => ({ ...entry, held_by: [] })) };
    expect(stepBadges(withSubGraph, notHeld, runMarks(run, PREVIEW)).total.onDisk).toBe(true);
    expect(stepBadges(withSubGraph, notHeld, runMarks(run)).total.onDisk).toBe(false);
    const targeted = { ...run, started: { targets: ['total'] } as unknown as RunStartedData };
    expect(stepBadges(withSubGraph, notHeld, runMarks(targeted)).total.onDisk).toBe(true);
  });
});

describe('savedOnDisk for steps never saved and steps partly saved', () => {
  const computed: StepRunState = {
    status: 'computed',
    hash: 'hash-x',
    tier: null,
    planned: null,
    index: 0,
    total: 0,
    instances: { count: null, done: 0, computed: 0, cached: 0, skipped: 0 },
    seconds: null,
    error: null,
    chain: null,
  };

  it('trusts the start preview over the target: a checkpoint: never target is not saved', () => {
    const refused = step('x', { pinned: false, checkpoint: 'memory-only' });
    expect(savedOnDisk(step('x'), computed, refused, true)).toBe(false);
    expect(savedOnDisk(step('x'), computed, undefined, true)).toBe(true);
  });

  it('counts a fanned out step some tier partly holds as drawable, and says how much', () => {
    const partly = step('x', { fanned_out: true, instances: 3, instances_held: { user: 2 } });
    expect(partlyHeld(partly)).toEqual({ count: 2, of: 3, withData: false });
    expect(savedOnDisk(partly, undefined)).toBe(true);
    expect(partlyHeld(step('x', { held_by: ['user'], instances: 3, instances_held: { user: 3 } }))).toBeNull();
    expect(partlyHeld(step('x'))).toBeNull();
  });

  it('counts over the files with data when the preview knows some are empty', () => {
    const windowed = { fanned_out: true, instances: 3322, instances_empty: 3316 };
    const partly = step('x', {
      ...windowed,
      instances_held: { user: 549 },
      instances_held_data: { user: 4 },
    });
    expect(partlyHeld(partly)).toEqual({ count: 4, of: 6, withData: true });
    expect(holdingTiers(partly)).toEqual([]);

    const whole = step('x', {
      ...windowed,
      instances_held: { user: 3320 },
      instances_held_data: { user: 6, survey: 0 },
    });
    expect(holdingTiers(whole)).toEqual(['user']);
    expect(partlyHeld(whole)).toBeNull();
    expect(savedOnDisk(whole, undefined)).toBe(true);

    const none = step('x', { ...windowed, instances_held: { user: 100 }, instances_held_data: { user: 0 } });
    expect(partlyHeld(none)).toBeNull();
    expect(savedOnDisk(none, undefined)).toBe(false);
  });
});

describe('includeProgress', () => {
  const cached = parseRunEvents(cachedText);
  const level = {
    ...findInclude(withSubGraph, CHAIN)!,
    steps: ['plan_dives', 'query_ncei', 'scan_raw_config', 'build_cal_mapping', 'read_raw', 'dive_sv', 'dive_file_mvbs', 'dive_cell_stats'],
  };
  const upTo = (seq: number) => reduceEvents(initialRunState('r1'), cached.filter((event) => event.seq <= seq)).steps;

  it('counts the members the run uses that are done, then says complete', () => {
    // scan_raw_config is pruned and dive_cell_stats untargeted: six members in the run.
    expect(includeProgress(level, upTo(2))).toBe('0 of 6 done');
    expect(includeProgress(level, upTo(10))).toBe('3 of 6 done');
    // dive_sv and dive_file_mvbs still run, with their three items each finished.
    expect(includeProgress(level, upTo(17))).toBe('4 of 6 done, 6 of 6 items');
    expect(includeProgress(level, upTo(19))).toBe('complete');
  });

  /** A member's state with a status, and item counts for a mapped one. */
  const member = (status: StepStatus, count: number | null = null, done = 0): StepRunState => ({
    status,
    tier: null,
    hash: null,
    planned: 'compute',
    index: 0,
    total: 0,
    instances: { count, done, computed: done, cached: 0, skipped: 0 },
    seconds: null,
    error: null,
    chain: null,
  });
  const chain = (steps: string[]) => ({ ...level, steps });

  it('does not count a stopped member as done', () => {
    const steps = { a: member('computed'), b: member('stopped'), c: member('skipped') };
    expect(includeProgress(chain(['a', 'b', 'c']), steps)).toBe('2 of 3 done');
    expect(includeProgress(chain(['a', 'b']), { ...steps, b: member('not-run') })).toBe('1 of 2 done');
  });

  it('adds the items of the mapped members running', () => {
    const steps = {
      read: member('running', 300, 160),
      combine: member('running', 300, 150),
      plan: member('hit-user-cache'),
      sv: member('queued'),
    };
    expect(includeProgress(chain(['plan', 'read', 'combine', 'sv']), steps)).toBe('1 of 4 done, 310 of 600 items');
    expect(includeProgress(chain(['plan', 'sv']), { ...steps, sv: member('running') })).toBe('1 of 2 done');
  });

  it('says failed, and nothing for a sub-recipe the run does not use', () => {
    const steps = reduceEvents(initialRunState('r1'), [
      ...cached.filter((event) => event.seq <= 10),
      event(11, 'step_failed', { step: 'read_raw', index: 5, total: 8, error_type: 'OSError', message: 'gone' }),
    ]).steps;
    expect(includeProgress(level, steps)).toBe('failed');
    const outside = { ...level, steps: ['scan_raw_config', 'dive_cell_stats'] };
    expect(includeProgress(outside, upTo(19))).toBeNull();
    expect(includeProgress(level, {})).toBeNull();
  });

  it('reaches the include box only with the steps of a run going', () => {
    const options = { drill: [], connected: false, selected: null, expandedSteps: new Set<string>(), expandedBoxes: new Set<string>() };
    const box = (runSteps?: Record<string, StepRunState> | null) =>
      buildView(withSubGraph, { ...options, runSteps }).nodes.find((node) => node.id === CHAIN);
    const running = reduceEvents(initialRunState('r1'), [
      event(1, 'step_finished', { step: 'chain_inc', disposition: 'computed', tier: null, hash: 'h', index: 2, total: 4 }),
      event(2, 'step_started', { step: 'leaf_add', index: 3, total: 4, instances: null, chain: null }),
    ]).steps;
    const live = box(running);
    expect(live?.kind === 'include' && live.data.progress).toBe('1 of 2 done');
    for (const none of [box(), box(null)]) expect(none?.kind === 'include' && none.data.progress).toBeNull();
    expect(layoutKey(buildView(withSubGraph, options), 'RIGHT')).toBe(
      layoutKey(buildView(withSubGraph, { ...options, runSteps: running }), 'RIGHT'),
    );
  });
});

describe('a mapped chain with a forecast', () => {
  // The fixture's chain sv, window, count on three steps of the with_sub graph.
  const NAMES: Record<string, string> = { sv: 'chain_inc', window: 'leaf_add', count: 'total' };
  const renamed = (text: string) =>
    parseRunEvents(text.replace(/"(sv|window|count)"(?!: \d)/g, (_, name: string) => `"${NAMES[name]}"`));
  const windowed = renamed(windowedText);
  const unindexed = renamed(unindexedText);
  const state = (events: RunEvent[], seq: number) =>
    reduceEvents(initialRunState('r1'), events.filter((item) => item.seq <= seq));
  const badges = (events: RunEvent[], seq: number) => stepBadges(withSubGraph, null, runMarks(state(events, seq)));

  it('settles a cached step at once, marks what the window left, and counts the files with work', () => {
    for (const seq of [10, 14, 17]) {
      const { chain_inc: sv, leaf_add: window, total: count } = badges(windowed, seq);
      expect(sv).toMatchObject({ actual: 'running', progress: null, settled: 'Cached in user, 2 of 2 files' });
      expect([settledInRun(sv), runningNow(sv)]).toEqual([true, false]);
      expect(window.narrowed).toEqual({
        text: '2 of 6',
        title: '2 of 6 files have data in the window; 4 skipped',
      });
      const done = seq === 17 ? 1 : 0;
      expect(count.progress).toEqual({ done, count: 2, title: `${done} of 2 files done` });
      expect([settledInRun(count), runningNow(count)]).toEqual([false, true]);
    }
  });

  it('counts the files checked while the window is not known, then what it left', () => {
    const going = badges(unindexed, 13);
    expect(going.leaf_add).toMatchObject({ narrowed: null, progress: { done: 3, count: 6, title: '3 of 6 files checked' } });
    expect(badges(unindexed, 26).leaf_add).toMatchObject({ narrowed: { text: '2 of 6' }, progress: null });
  });

  it('drops the progress chip as a step ends, when its own counts can differ from its chain', () => {
    const event = (seq: number, kind: string, data: Record<string, unknown>): RunEvent => ({ seq, time: seq, kind, run_id: 'x', data });
    const none = { compute: 0, cached: 0, empty: 0, skipped: 0, tier: null };
    const events = [
      event(1, 'chain_started', {
        step: 'leaf_add', chain: ['leaf_add', 'total'], instances: 2, unit: 'file', work: 1, narrowed_by: null,
        members: { leaf_add: { ...none, compute: 1, cached: 1 }, total: { ...none, compute: 1, cached: 1 } },
      }),
      event(2, 'step_started', { step: 'leaf_add', index: 1, total: 2, instances: 2, chain: ['leaf_add', 'total'] }),
      event(3, 'instance_finished', {
        step: 'leaf_add', members: { leaf_add: 'computed', total: 'computed' }, instance: 0, count: 2, seconds: 1,
        work: true, empty: [], progress: { done: 1, work_done: 1, work: 1, unchecked: 0, with_data: null, eta_seconds: 0 },
      }),
      event(4, 'step_finished', {
        step: 'leaf_add', disposition: 'computed', index: 1, total: 2,
        instances: { count: 2, computed: 1, cached: 1, skipped: 0, empty_computed: 0, empty_cached: 0 },
      }),
    ];
    expect(badges(events, 3).leaf_add.progress).toMatchObject({ done: 1, count: 1 });
    expect(badges(events, 4).leaf_add).toMatchObject({ actual: 'computed', progress: null });
    // A step stopped early keeps how far its chain got.
    const failed = event(4, 'step_failed', { step: 'total', index: 2, total: 2, chain: ['leaf_add', 'total'] });
    expect(badges([...events.slice(0, 3), failed], 4).leaf_add).toMatchObject({ actual: 'stopped', progress: { done: 1, count: 1 } });
  });

  it.each([
    ['fails', { kind: 'step_failed', data: { step: 'total', index: 5, total: 6, chain: ['chain_inc', 'leaf_add', 'total'] } }],
    ['is cancelled', { kind: 'run_finished', data: { status: 'cancelled' } }],
  ])('keeps a settled step settled when its chain %s', (_, end) => {
    const stop = { seq: 18, time: 18, run_id: 'x', ...end };
    const run = reduceEvents(state(windowed, 17), [stop]);
    const marks = stepBadges(withSubGraph, null, runMarks(run));
    expect(marks.chain_inc).toMatchObject({ actual: 'stopped', progress: null, settled: 'Cached in user, 2 of 2 files' });
    expect([settledInRun(marks.chain_inc), settledInRun(marks.leaf_add)]).toEqual([true, false]);
    expect(settledText(run.steps.chain_inc)).toBe('cached in user, 2 of 2 files');
    expect(settledText(run.steps.leaf_add)).toBeNull();
    const include = (steps: string[]) => ({ ...findInclude(withSubGraph, CHAIN)!, steps });
    expect(includeProgress(include(['chain_inc']), run.steps)).toBe('complete');
    expect(includeProgress(include(['chain_inc', 'leaf_add']), run.steps)).toBe('1 of 2 done');

    // A step that computed a file after all was really stopped.
    const computing = windowed.map((item) =>
      item.seq === 17 ? { ...item, data: { ...item.data, members: { chain_inc: 'computed', leaf_add: 'computed', total: 'computed' } } } : item,
    );
    const stopped = reduceEvents(state(computing, 17), [stop]);
    expect(settledText(stopped.steps.chain_inc)).toBeNull();
    expect(includeProgress(include(['chain_inc']), stopped.steps)).toBe('0 of 1 done');
  });

  it('agrees with itself once the run has finished', () => {
    const { chain_inc: sv, leaf_add: window, total: count } = badges(windowed, 26);
    expect(sv).toMatchObject({ actual: 'hit-user-cache', progress: null, settled: 'Cached in user, 2 of 2 files' });
    expect(doneInRun(sv)).toBe(true);
    expect(window).toMatchObject({ narrowed: { text: '2 of 6' }, progress: null });
    expect(count).toMatchObject({ progress: null, settled: null });
  });

  it('counts settled members as done and the files of the chain once in a sub-recipe', () => {
    const include = (steps: string[]) => ({ ...findInclude(withSubGraph, CHAIN)!, steps });
    const live = state(windowed, 17).steps;
    expect(includeProgress(include(['chain_inc', 'leaf_add', 'total']), live)).toBe('1 of 3 done, 1 of 2 files');
    expect(includeProgress(include(['chain_inc']), live)).toBe('complete');
    // Every file forecast to have work came out empty.
    const none = { ...live.total, work: { done: 0, total: 0, unit: 'file', checking: false } };
    expect(includeProgress(include(['chain_inc', 'total']), { ...live, total: none })).toBe('1 of 2 done');
    expect(stepBadges(withSubGraph, null, { steps: { total: none }, live: true, preview: null }).total.progress).toBeNull();
    expect(includeProgress(include(['leaf_add', 'total']), state(unindexed, 13).steps)).toBe('0 of 2 done, 3 of 6 files');
    const options = { drill: [], connected: false, selected: null, expandedSteps: new Set<string>(), expandedBoxes: new Set<string>() };
    const only: Record<string, StepBadge> = { ...badges(windowed, 17), leaf_add: badges(windowed, 17).chain_inc };
    const box = (marks: typeof only) => buildView(withSubGraph, { ...options, badges: marks }).nodes.find((node) => node.id === CHAIN);
    expect(box(badges(windowed, 17))).toMatchObject({ data: { status: 'running' } });
    expect(box(only)).toMatchObject({ data: { status: null } });
  });

  it('words the survey sized chain and a step with no data', () => {
    const run = reduceEvents(initialRunState('r1'), parseRunEvents(chainsText).slice(0, 3));
    expect(run.steps.read_raw.settled).toEqual({ kind: 'not-needed', text: 'not needed' });
    expect(run.steps.compute_sv.settled).toEqual({ kind: 'cached', text: 'cached in survey, 6 of 6 files' });
    expect(run.steps.dive_sv).toMatchObject({ narrowed: { kept: 6, total: 3322 }, work: { done: 1, total: 6 } });
    const raw = { ...run.steps.read_raw, status: 'skipped' as const };
    expect(settledText(raw)).toBe('not needed');
    const marks = (step: StepRunState) => stepBadges(withSubGraph, null, { steps: { total: step }, live: true, preview: null }).total;
    expect(marks(raw).settled).toBe('Not needed for any file in this run');
    const empty = marks({ ...raw, status: 'computed', settled: { kind: 'no-data', text: 'no data' } });
    expect(empty.settled).toBe('No data: every result came out empty');
    expect([settledInRun(empty), doneInRun(empty)]).toEqual([true, false]);
    const loaded = marks({ ...raw, status: 'hit-user-cache', settled: { kind: 'cached', text: 'loaded from cache' } });
    expect(loaded.settled).toBe('Loaded from cache');
  });
});
