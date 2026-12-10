import { act, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { LogEntry } from '../src/api/models';
import { blockTitle, filterLogs, groupEntries, lastEntries, NO_FILTER, stepsOf } from '../src/logs/logList';
import { LogsPane } from '../src/logs/LogsPane';
import { ProblemList, previewProblems, RunFailureList } from '../src/problems/ProblemsPane';
import { parseRunEvents, type RunEvent } from '../src/runs/events';
import { failedSteps, initialRunState, reduceEvents } from '../src/runs/reducer';
import { openStepLog, useRunStore } from '../src/runs/store';
import { useSessionStore } from '../src/state/session';
import { useView } from '../src/state/view';
import chainsText from './fixtures/chains.events.jsonl?raw';
import failingText from './fixtures/failing.events.jsonl?raw';
import windowedText from './fixtures/windowed.events.jsonl?raw';
import { mockApi, renderWithClient, withSubGraph } from './helpers';

const SID = '20261013-153012-a1b2c3';
const failing = parseRunEvents(failingText);

function entry(seq: number, step: string | null, stream: string, text: string): LogEntry {
  return { seq, time: seq, step, stream, text, buffered: false, instance: null };
}

const ENTRIES = [
  entry(1, 'start', 'stdout', 'reading 3 files'),
  entry(2, 'start', 'stderr', 'Warning: slow disk'),
  entry(3, 'blow', 'logging', 'INFO starting blow'),
  entry(4, 'blow', 'traceback', 'Traceback\nRuntimeError: boom'),
  entry(5, null, 'stdout', 'run summary'),
];

function runRecord(id: string, status: string) {
  return { id, session: SID, status, created: '2026-10-14T10:00:00Z', started: '2026-10-14T10:00:01Z' };
}

/** The failing fixture run held as the last finished run. */
function holdFailingRun() {
  const store = useRunStore.getState();
  store.resetFor(SID);
  store.begin('r2');
  store.apply('r2', failing);
  store.finish('r2');
}

beforeEach(() => {
  useSessionStore.getState().setSid(null);
  useView.getState().resetScope();
  useRunStore.getState().resetFor(null);
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('logList', () => {
  it('filters by step, stream and text', () => {
    expect(filterLogs(ENTRIES, { ...NO_FILTER, step: 'blow' }).map((item) => item.seq)).toEqual([3, 4]);
    expect(filterLogs(ENTRIES, { ...NO_FILTER, stream: 'stdout' }).map((item) => item.seq)).toEqual([1, 5]);
    expect(filterLogs(ENTRIES, { ...NO_FILTER, text: 'BOOM' }).map((item) => item.seq)).toEqual([4]);
    expect(filterLogs(ENTRIES, { step: 'start', stream: 'stderr', text: '' }).map((item) => item.seq)).toEqual([2]);
    expect(filterLogs(ENTRIES, NO_FILTER)).toHaveLength(5);
  });

  it('lists the steps with entries and keeps the newest entries', () => {
    expect(stepsOf(ENTRIES)).toEqual(['start', 'blow']);
    expect(lastEntries(ENTRIES, 2)).toEqual({ shown: ENTRIES.slice(3), hidden: 3 });
    expect(lastEntries(ENTRIES)).toEqual({ shown: ENTRIES, hidden: 0 });
  });
});

describe('LogsPane', () => {
  it('shows the run held by the store, filtered by step and stream', async () => {
    const user = userEvent.setup();
    mockApi({ [`GET /api/sessions/${SID}/runs`]: [runRecord('r2', 'failed'), runRecord('r1', 'completed')] });
    useSessionStore.getState().setSid(SID);
    holdFailingRun();
    renderWithClient(<LogsPane />);

    const log = screen.getByRole('log', { name: 'Run log' });
    expect(within(log).getByText(/RuntimeError: boom/)).toBeInTheDocument();
    await waitFor(() => expect(screen.getByRole('combobox', { name: 'Run' })).toHaveDisplayValue(/run 2: failed/));

    await user.selectOptions(screen.getByRole('combobox', { name: 'Stream' }), 'stdout');
    expect(within(log).queryByText(/RuntimeError/)).toBeNull();
    expect(within(log).getByText('No log entries.')).toBeInTheDocument();
  });

  it('opens on a step traceback from openStepLog', () => {
    mockApi({ [`GET /api/sessions/${SID}/runs`]: [runRecord('r2', 'failed')] });
    useSessionStore.getState().setSid(SID);
    holdFailingRun();
    renderWithClient(<LogsPane />);
    act(() => openStepLog('blow'));
    expect(useRunStore.getState().logStep).toBe('blow');
    expect(useRunStore.getState().logRun).toBe('r2');
    expect(screen.getByRole('combobox', { name: 'Step' })).toHaveValue('blow');
    const traceback = document.querySelector('[data-stream="traceback"]');
    expect(traceback).toHaveTextContent('RuntimeError: boom');
    expect(screen.getByRole('checkbox', { name: 'Follow' })).not.toBeChecked();
  });

  it('fetches the log of an older run from the server', async () => {
    const user = userEvent.setup();
    mockApi({
      [`GET /api/sessions/${SID}/runs`]: [runRecord('r2', 'failed'), runRecord('r1', 'completed')],
      'GET /api/runs/r1/log': {
        run_id: 'r1',
        step: null,
        stream: null,
        entries: [entry(7, 'start', 'stdout', 'from the server')],
        truncated: false,
      },
    });
    useSessionStore.getState().setSid(SID);
    holdFailingRun();
    renderWithClient(<LogsPane />);
    const select = screen.getByRole('combobox', { name: 'Run' });
    await waitFor(() => expect(within(select).getAllByRole('option')).toHaveLength(2));
    await user.selectOptions(select, 'r1');
    expect(await screen.findByText('from the server')).toBeInTheDocument();
  });

  it('says when the server sent only the end of a long log', async () => {
    mockApi({
      [`GET /api/sessions/${SID}/runs`]: [runRecord('r1', 'completed')],
      'GET /api/runs/r1/log': { run_id: 'r1', step: null, stream: null, entries: ENTRIES, truncated: true },
    });
    useSessionStore.getState().setSid(SID);
    useRunStore.getState().resetFor(SID);
    renderWithClient(<LogsPane />);
    expect(await screen.findByText('Only the last part of this long log is shown.')).toBeInTheDocument();
  });

  it('collects the steps once for the same entries', async () => {
    const user = userEvent.setup();
    mockApi({ [`GET /api/sessions/${SID}/runs`]: [runRecord('r2', 'failed')] });
    useSessionStore.getState().setSid(SID);
    holdFailingRun();
    // Only stepsOf reads `steps` while no step filter is set.
    const steps = vi.fn(() => ['blow']);
    const watched = Object.defineProperty(entry(99, null, 'stdout', 'watched'), 'steps', { get: steps });
    const last = useRunStore.getState().last!;
    useRunStore.setState({ last: { ...last, logs: [...last.logs, watched] } });
    renderWithClient(<LogsPane />);
    expect(screen.getByText('watched')).toBeInTheDocument();
    const reads = steps.mock.calls.length;
    expect(reads).toBeGreaterThan(0);
    await user.type(screen.getByRole('searchbox'), 'wat');
    expect(steps.mock.calls.length).toBe(reads);
  });

  it('asks for a run when the session has none', async () => {
    mockApi({ [`GET /api/sessions/${SID}/runs`]: [] });
    useSessionStore.getState().setSid(SID);
    useRunStore.getState().resetFor(SID);
    renderWithClient(<LogsPane />);
    expect(await screen.findByText(/No runs yet/)).toBeInTheDocument();
  });
});

/** An entry of one file of the chain `sv`. */
function fileEntry(seq: number, instance: number, step: string, text: string, stream = 'stdout'): LogEntry {
  return { ...entry(seq, step, stream, text), instance, chain: 'sv', label: `${'abc'[instance]}.raw` };
}

describe('the blocks of a mapped chain', () => {
  const windowed = parseRunEvents(windowedText);
  const LAST = 'D20241015-T050000.raw';

  it('gathers the lines of files that run at once, at the first line of each', () => {
    const done = { ...fileEntry(5, 0, '', 'file a.raw ... done (2.00s), 1 of 2', 'progress'), step: null, steps: ['sv'] };
    const items = groupEntries([
      entry(1, null, 'progress', 'sv: 2 files to compute'),
      fileEntry(2, 0, 'sv', 'a1'),
      fileEntry(3, 1, 'sv', 'b1'),
      fileEntry(4, 0, 'sv', 'a2'),
      done,
      fileEntry(6, 1, 'sv', 'b2'),
      entry(7, 'sv', 'progress', '[1/1] sv ... computed'),
    ]);
    const shape = items.map((item) => ('entries' in item ? [blockTitle(item), item.entries.map((e) => e.seq)] : item.seq));
    expect(shape).toEqual([1, ['file a.raw ... done (2.00s), 1 of 2', [2, 4]], ['file b.raw', [3, 6]], 7]);
  });

  it('leaves entries that name no chain as they are, and names a block without a label', () => {
    const before = [{ ...entry(1, 'sv', 'stdout', 'x'), instance: 2, chain: null }, entry(2, 'sv', 'stdout', 'y')];
    expect(groupEntries(before)).toEqual(before);
    const titles = groupEntries([
      { ...fileEntry(1, 0, 'sv', 'x'), label: null },
      { ...fileEntry(2, 1, 'sv', 'x'), label: '20' },
      fileEntry(3, 2, 'sv', 'tb', 'traceback'),
      { ...fileEntry(4, 3, 'sv', 'tb', 'traceback'), label: 'a.raw factor=2.5' },
      { ...fileEntry(5, 4, 'sv', 'x'), label: '2.5' },
      { ...fileEntry(6, 5, 'sv', 'x'), label: 'leg_1' },
    ]).map((item) => 'entries' in item && blockTitle(item));
    expect(titles).toEqual([
      'item 1',
      'item 20',
      'file c.raw ... failed',
      'item a.raw factor=2.5 ... failed',
      'item 2.5',
      'item leg_1',
    ]);
  });

  it('offers and matches every step of a summarized chain', () => {
    const logs = reduceEvents(initialRunState('r1'), parseRunEvents(chainsText).slice(0, 3)).logs;
    expect(stepsOf(logs)).toHaveLength(14);
    expect(filterLogs(logs, { ...NO_FILTER, step: 'read_raw' }).map((item) => item.seq)).toEqual([1]);
    expect(filterLogs(logs, { ...NO_FILTER, step: 'compute_sv' }).map((item) => item.seq)).toEqual([1, 3]);
  });

  /** The pane over a run going, given some events. */
  function openRun(events: RunEvent[]) {
    mockApi({ [`GET /api/sessions/${SID}/runs`]: [runRecord('r1', 'running')] });
    useSessionStore.getState().setSid(SID);
    const store = useRunStore.getState();
    store.resetFor(SID);
    store.begin('r1');
    store.apply('r1', events);
    renderWithClient(<LogsPane />);
  }
  const follow = () => screen.getByRole('checkbox', { name: 'Follow' });

  it('keeps the file running open and folds it once done', async () => {
    const user = userEvent.setup();
    openRun(windowed.slice(0, 19));
    expect(screen.getByText(/window: 2 of 6 files have data in the window; 4 skipped/)).toBeInTheDocument();
    expect(screen.queryByText(/start \(6 instances\)/)).toBeNull();
    const first = screen.getByText(/T040000.raw ... done \(0.08s\), 1 of 2/);
    expect(first.closest('details')).not.toHaveAttribute('open');
    expect(screen.getByText(`file ${LAST}`).closest('details')).toHaveAttribute('open');
    expect(screen.getByText('counted 6 pings')).toBeInTheDocument();
    expect(screen.queryByText('counted 4 pings')).toBeNull();

    act(() => useRunStore.getState().apply('r1', windowed.slice(19, 20)));
    expect(screen.queryByText('counted 6 pings')).toBeNull();
    expect(follow()).toBeChecked();

    // Opening a block is reading it, so the list stops following.
    await user.click(first);
    expect(screen.getByText('counted 4 pings')).toBeInTheDocument();
    expect(follow()).not.toBeChecked();
    await user.click(first);
    expect(screen.queryByText('counted 4 pings')).toBeNull();
  });

  it('does not fold the file being read when it finishes', async () => {
    const user = userEvent.setup();
    openRun(windowed.slice(0, 19));
    await user.click(follow());
    act(() => useRunStore.getState().apply('r1', windowed.slice(19)));
    expect(screen.getByText('counted 6 pings')).toBeInTheDocument();
  });

  it('opens the blocks under a filter', async () => {
    const user = userEvent.setup();
    openRun(windowed);
    expect(screen.queryByText(/counted/)).toBeNull();
    await user.type(screen.getByRole('searchbox'), 'counted');
    expect(screen.getAllByText(/counted/)).toHaveLength(2);
    expect(screen.getByText(`file ${LAST}`)).toBeInTheDocument();
    await user.clear(screen.getByRole('searchbox'));
    expect(screen.queryByText(/counted/)).toBeNull();

    await user.selectOptions(screen.getByRole('combobox', { name: 'Stream' }), 'stdout');
    expect(screen.getAllByText(/counted/)).toHaveLength(2);
    await user.selectOptions(screen.getByRole('combobox', { name: 'Stream' }), '');
    await user.selectOptions(screen.getByRole('combobox', { name: 'Step' }), 'count');
    expect(screen.getAllByText(/counted/)).toHaveLength(2);
    expect(screen.queryByText(/windows touch this dataset/)).toBeNull();
    // A step with nothing to compute has the summary and the files that read it.
    await user.selectOptions(screen.getByRole('combobox', { name: 'Step' }), 'sv');
    expect(screen.getByText(/sv: cached in user, 2 of 2 files/)).toBeInTheDocument();
  });

  it('shows a traceback inside a block, also one the user folded', async () => {
    const user = userEvent.setup();
    openRun(parseRunEvents(chainsText));
    const heading = screen.getByText('file b.raw ... failed');
    expect(screen.getByText(/OSError: gone/)).toBeInTheDocument();
    act(() => openStepLog('e'));
    expect(follow()).not.toBeChecked();
    await user.click(screen.getByText('file b.raw ... failed'));
    expect(screen.queryByText(/OSError: gone/)).toBeNull();
    expect(heading).not.toBeInTheDocument();
    act(() => openStepLog('e'));
    expect(document.querySelector('[data-stream="traceback"]')).toHaveTextContent('OSError: gone');
  });

  it('keeps the newest entries of a long log, whatever block they are in', () => {
    const logs = Array.from({ length: 6000 }, (_, seq) => fileEntry(seq, seq % 3, 'sv', `line ${seq}`));
    const { shown, hidden } = lastEntries(logs);
    expect(hidden).toBe(1000);
    const blocks = groupEntries(shown);
    expect(blocks).toHaveLength(3);
    expect(blocks.reduce((sum, item) => sum + ('entries' in item ? item.entries.length : 0), 0)).toBe(5000);
  });
});

describe('Problems pane additions', () => {
  it('lists the failed steps of the last run; a click selects the step and opens its log', async () => {
    const user = userEvent.setup();
    holdFailingRun();
    const failures = failedSteps(useRunStore.getState().last!);
    const graph = structuredClone(withSubGraph);
    renderWithClient(<RunFailureList failures={failures} graph={graph} />);
    await user.click(screen.getByRole('button', { name: /blow/ }));
    expect(useView.getState().selected).toEqual({ kind: 'step', id: 'blow' });
    expect(useRunStore.getState().logStep).toBe('blow');
  });

  it('shows the preview warnings and blockers as warnings', () => {
    const problems = previewProblems({
      recipe: 'r',
      version: '1',
      mode: 'all',
      targets: [],
      force_steps: [],
      tiers: {},
      write_tier: null,
      steps: [],
      blockers: ['start'],
      warnings: ['survey tier not reachable'],
    });
    renderWithClient(<ProblemList problems={problems} graph={null} />);
    expect(screen.getByText('Preview: survey tier not reachable')).toBeInTheDocument();
    expect(screen.getByText(/later runs start before them: start/)).toBeInTheDocument();
  });
});
