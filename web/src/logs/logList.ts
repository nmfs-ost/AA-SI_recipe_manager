/** Filtering and grouping the run log for the Logs pane. Pure. */
import type { LogEntry } from '../api/models';
import { PROGRESS_STREAM } from '../runs/progress';

export const LOG_STREAMS = ['progress', 'stdout', 'stderr', 'logging', 'traceback'] as const;

/** How many filtered entries the pane lists, the newest kept. */
export const LOG_LIMIT = 5000;

export interface LogFilter {
  /** A step id, or '' for every step. */
  step: string;
  /** A stream, or '' for every stream. */
  stream: string;
  /** Text the entry must contain, case insensitive. */
  text: string;
}

export const NO_FILTER: LogFilter = { step: '', stream: '', text: '' };

export function filterLogs(entries: LogEntry[], filter: LogFilter): LogEntry[] {
  const text = filter.text.trim().toLowerCase();
  return entries.filter(
    (entry) =>
      (!filter.step || entry.step === filter.step || Boolean(entry.steps?.includes(filter.step))) &&
      (!filter.stream || entry.stream === filter.stream) &&
      (!text || entry.text.toLowerCase().includes(text)),
  );
}

/** Step ids with entries, in first seen order, with those a chain's summary covers. */
export function stepsOf(entries: LogEntry[]): string[] {
  const steps = new Set<string>();
  for (const entry of entries) {
    if (entry.step) steps.add(entry.step);
    entry.steps?.forEach((step) => steps.add(step));
  }
  return [...steps];
}

/** The last `limit` entries, and how many earlier ones are hidden. */
export function lastEntries(entries: LogEntry[], limit = LOG_LIMIT): { shown: LogEntry[]; hidden: number } {
  const hidden = Math.max(0, entries.length - limit);
  return { shown: hidden ? entries.slice(hidden) : entries, hidden };
}

/** An instance as text for an entry's prefix, or ''. */
export function instanceText(instance: unknown): string {
  if (instance === null || instance === undefined) return '';
  return typeof instance === 'string' ? instance : JSON.stringify(instance);
}

/** The log of one file (or other item) of a mapped chain. */
export interface FileBlock {
  key: string;
  chain: string;
  instance: unknown;
  label: string | null;
  /** The line of the finished file, with its time; absent before, and for a file without work. */
  done: LogEntry | null;
  failed: boolean;
  /** Its other entries. */
  entries: LogEntry[];
}

/**
 * Gather the entries of each file into a block, at the place of its first
 * entry. Files that run at once write in turns, so a block is found by its
 * chain and instance, not by what it follows. Entries of no file, and those
 * of runs recorded before entries named their chain, stay as they are.
 */
export function groupEntries(entries: LogEntry[]): (LogEntry | FileBlock)[] {
  const items: (LogEntry | FileBlock)[] = [];
  const blocks = new Map<string, FileBlock>();
  for (const entry of entries) {
    const { chain, instance } = entry;
    if (!chain || instance === null || instance === undefined) {
      items.push(entry);
      continue;
    }
    const key = `${chain}/${instanceText(instance)}`;
    let block = blocks.get(key);
    if (!block) {
      block = { key, chain, instance, label: entry.label ?? null, done: null, failed: false, entries: [] };
      blocks.set(key, block);
      items.push(block);
    }
    if (entry.stream === PROGRESS_STREAM) block.done = entry;
    else block.entries.push(entry);
    if (entry.stream === 'traceback') block.failed = true;
  }
  return items;
}

/**
 * Whether a label names a file, since entries do not carry their chain's unit.
 * A number, and a swept instance such as "factor=2.5", is an item.
 */
function isFileName(label: string): boolean {
  return /[^.].*\.[^.]+$/.test(label) && !label.includes('=') && Number.isNaN(Number(label));
}

/** A block's heading: the finished file's line, else its name in the same form, "file a.raw" or "item 3 ... failed". */
export function blockTitle({ done, failed, instance, label }: FileBlock): string {
  if (done) return done.text;
  const name = label ?? String(Number(instance) + 1);
  return `${isFileName(name) ? 'file' : 'item'} ${name}${failed ? ' ... failed' : ''}`;
}
