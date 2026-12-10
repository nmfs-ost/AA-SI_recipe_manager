/**
 * How the client words step statuses, shared by the marks (badges.ts) and the
 * progress lines (progress.ts). The server's tail.py words its progress lines
 * the same; test/fixtures/progress.expected.json keeps the two in step.
 */

/** How the client names the pruned and skipped statuses: a later step's saved result stands in. */
export const SKIPPED_CACHED = 'skipped: cached';

/** The tooltip of a pruned or skipped step. */
export const SKIPPED_CACHED_TITLE = "Skipped: a later step's saved result is loaded instead";

/** How the client names the untargeted status. */
export const NOT_NEEDED = 'not needed';

/** The tooltip of an untargeted step. */
export const NOT_NEEDED_TITLE = 'Not needed for the run target';

/** A step read from the survey tier. */
export const LOADED_SURVEY = 'loaded from survey cache';

/** A step read from the user tier. */
export const LOADED_USER = 'loaded from user cache';

/** A step of a mapped chain that no file needs; the run target may well need the chain. */
export const CHAIN_NOT_NEEDED = 'not needed';

/** The tooltip of a mapped step that no file needs. */
export const CHAIN_NOT_NEEDED_TITLE = 'Not needed for any file in this run';

/** A mapped step whose every result came out empty. */
export const NO_DATA = 'no data';

/** The tooltip of a mapped step whose every result came out empty. */
export const NO_DATA_TITLE = 'No data: every result came out empty';

/** A mapped step that loaded its results and computed only empty ones. */
export const LOADED_ANY = 'loaded from cache';
