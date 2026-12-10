import { echogramCandidate, opLabel, type StepNode as GraphStep } from '../../api/graph';
import { Prose } from '../../Prose';
import {
  doneInRun,
  notNeeded,
  runningNow,
  settledInRun,
  skippedCached,
  tierLetter,
  type StepBadge,
} from '../../runs/badges';
import { NOT_NEEDED_TITLE, SKIPPED_CACHED_TITLE } from '../../runs/wording';
import { clip, firstSentence, plainText } from '../../text';
import type { Badge } from '../buildView';
import {
  Badges,
  Done,
  ExpandButton,
  Handles,
  Icon,
  IconButton,
  Settled,
  Spinner,
  stateClass,
  Waiting,
  WAITING_TITLE,
  useDiagram,
  type ViewNodeProps,
} from './common';

const BADGE_CLASS: Record<Badge, string> = {
  'per item': 'rc-node-badge-map',
  collects: 'rc-node-badge-map',
  sweep: '',
  checkpoint: 'rc-node-badge-checkpoint',
  'writes files': 'rc-node-badge-sink',
  custom: 'rc-node-badge-custom',
};

const LETTER_TITLE = { S: 'survey cache', U: 'user cache', M: 'already done (marker)' };

/** Class names for a step's run marks: prediction outline, actual fill, stale, survey backed. */
export function badgeClass(badge: StepBadge | null): string {
  if (!badge) return '';
  // Grey, not the green of a computed step, when every result came out empty.
  const actual = badge.actual === 'computed' && settledInRun(badge) ? 'skipped' : badge.actual;
  return [
    badge.predicted && `rc-pred-${badge.predicted}`,
    actual && `rc-actual-${actual}`,
    runningNow(badge) && 'rc-running',
    badge.stale && 'rc-stale',
    badge.surveyBacked && 'rc-survey-backed',
  ]
    .filter(Boolean)
    .join(' ');
}

/**
 * The step's place in the run, drawn over its bottom right corner: a clock
 * while it waits, a spinner while it runs, a checkmark once done, and a muted
 * one as soon as a mapped step is known to have nothing to compute.
 */
function RunStatus({ badge }: { badge: StepBadge }) {
  const running = runningNow(badge);
  const done = doneInRun(badge);
  const settled = settledInRun(badge);
  if (!badge.waiting && !running && !done && !settled) return null;
  return (
    <div className="rc-run-marks rc-run-status">
      {badge.waiting && <Waiting />}
      {running && <Spinner />}
      {done && <Done />}
      {settled && <Settled title={badge.settled!} />}
    </div>
  );
}

/**
 * The marks drawn over a step's top right corner: what its time window left
 * of the files, instance progress, the S, U or M letter and the saved
 * indicator. Like the run status they sit outside the node's flow, so a change
 * never resizes the node (which would lay the diagram out again).
 */
function RunMarks({ badge }: { badge: StepBadge }) {
  const letter = tierLetter(badge);
  const saved = badge.saved;
  if (!badge.narrowed && !badge.progress && !letter && !saved && !badge.willSave) return null;
  return (
    <div className="rc-run-marks">
      {badge.narrowed && (
        <span className="rc-run-mark rc-run-narrowed" title={badge.narrowed.title}>
          {badge.narrowed.text}
        </span>
      )}
      {badge.progress && (
        <span className="rc-run-mark rc-run-progress" title={badge.progress.title ?? 'Instances done'}>
          {badge.progress.done}/{badge.progress.count ?? '?'}
        </span>
      )}
      {letter && (
        <span className={`rc-run-mark rc-run-letter rc-letter-${letter}`} title={LETTER_TITLE[letter]}>
          {letter}
        </span>
      )}
      {saved && (
        <span
          className="rc-run-mark rc-run-saved"
          title={`A result for the current hash is saved in the ${saved === 'S' ? 'survey' : 'user'} cache`}
        >
          <Icon icon="disk" />
          {saved}
        </span>
      )}
      {badge.willSave && (
        <span className="rc-run-mark rc-run-saved rc-run-pending" title="Will be saved this run">
          <Icon icon="disk" />
        </span>
      )}
    </div>
  );
}

/** The eye icon's look and tooltip: saved, partly saved, never saved, or saved by a run first. */
export function eyeLook(badge: StepBadge | null, checkpoint: GraphStep['checkpoint']): { title: string; className: string } {
  const partly = badge?.partly;
  if (partly) {
    return {
      title: `${partly.count} of ${partly.of ?? '?'} ${partly.withData ? 'files with data' : 'instances'} saved: show draws them`,
      className: 'rc-eye-saved rc-eye-part',
    };
  }
  if (badge?.onDisk) return { title: 'Show in the echogram pane', className: 'rc-eye-saved' };
  if (checkpoint === 'never') {
    return { title: "Never saved (checkpoint: never in the recipe), so it can't be drawn", className: 'rc-eye-off' };
  }
  return { title: 'Not saved: show runs to this step first and saves it', className: 'rc-eye-off' };
}

/** The save icon's look and tooltip for the recipe's checkpoint setting. */
export function checkpointLook(checkpoint: GraphStep['checkpoint']): {
  title: string;
  className: string;
  icon: 'disk' | 'diskOutline';
} {
  if (checkpoint === 'always') {
    return { title: 'Checkpoint: always in the recipe; click removes it', className: 'rc-save-on', icon: 'disk' };
  }
  if (checkpoint === null) {
    return { title: 'Make this a checkpoint (checkpoint: always)', className: 'rc-save-off', icon: 'diskOutline' };
  }
  return {
    title: `checkpoint: ${checkpoint} in the recipe; click sets always`,
    className: 'rc-save-set',
    icon: 'diskOutline',
  };
}

/** The step's tooltip for its run status, when the status needs one. */
function statusTitle(badge: StepBadge): string | undefined {
  if (badge.actual === 'failed') return 'Failed: click to open its log';
  if (badge.waiting) return WAITING_TITLE;
  if (skippedCached(badge)) return SKIPPED_CACHED_TITLE;
  if (notNeeded(badge)) return NOT_NEEDED_TITLE;
  return undefined;
}

/** A recipe step: id and op, ports, badges, run marks and, expanded, its parameters. */
export function StepNode({ data }: ViewNodeProps<'step'>) {
  const { node } = data;
  const { step, badges, expanded, params, badge } = node.data;
  const { toggleStepExpanded, runToHere, canRun, showEchogram, toggleCheckpoint, canEdit } = useDiagram();
  const inPorts = step.inputs.map((port) => ({
    id: `in:${port.name}`,
    label: port.name,
    title: `${port.name}${port.type ? ` (${port.type})` : ''}`,
  }));
  const outPorts = step.outputs.map((port) => ({
    id: `out:${port.name}`,
    label: port.name,
    title: `${port.name}${port.type ? ` (${port.type})` : ''}`,
  }));
  const checkpointed = step.checkpoint === 'always';
  const eye = eyeLook(badge, step.checkpoint);
  const save = checkpointLook(step.checkpoint);
  const editable = canEdit?.(step.document) ?? false;
  // What the run found comes before what the preview expected.
  const found = badge && (settledInRun(badge) || doneInRun(badge)) ? badge.settled : null;
  const title = found ?? badge?.note ?? (badge ? statusTitle(badge) : undefined);

  return (
    <div
      className={`rc-node rc-step ${stateClass(node)} ${badgeClass(badge)}${checkpointed ? ' rc-checkpointed' : ''}`}
      title={title}
    >
      <Handles inPorts={inPorts} outPorts={outPorts} input output bus="both" />
      {badge && <RunMarks badge={badge} />}
      {badge && <RunStatus badge={badge} />}
      {badge?.stale && <span className="rc-stale-corner" title="The hash changed since the result shown" />}
      <div className="rc-step-head">
        <div className="rc-step-id">{step.id}</div>
        {runToHere && (
          <IconButton
            icon="play"
            title={checkpointed ? 'Run to here (a checkpoint in the recipe)' : 'Run to here'}
            className="rc-node-tool rc-play"
            disabled={!canRun}
            onClick={() => runToHere(step.id)}
          />
        )}
        {showEchogram && echogramCandidate(step) && (
          <IconButton
            icon="eye"
            title={eye.title}
            className={`rc-node-tool rc-eye ${eye.className}`}
            onClick={() => showEchogram(step.id)}
          />
        )}
        {toggleCheckpoint && (
          <IconButton
            icon={save.icon}
            title={editable ? save.title : `checkpoint: ${step.checkpoint ?? 'not set'} (this file is read only here)`}
            className={`rc-node-tool rc-save ${save.className}`}
            disabled={!editable}
            onClick={() => toggleCheckpoint(step.id, !checkpointed)}
          />
        )}
        <ExpandButton expanded={expanded} what="parameters" onClick={() => toggleStepExpanded(step.id)} />
      </div>
      <div className="rc-step-op">{opLabel(step)}</div>
      {step.description && (
        <div className="rc-step-description" title={plainText(step.description)}>
          <Prose text={firstSentence(step.description)} />
        </div>
      )}
      <Badges
        items={badges.map((badge) => (
          <span key={badge} className={`rc-node-badge ${BADGE_CLASS[badge]}`}>
            {badge}
          </span>
        ))}
      />
      {expanded &&
        (params.length === 0 ? (
          <div className="rc-step-params rc-box-empty">No parameters.</div>
        ) : (
          <table className="rc-step-params">
            <tbody>
              {params.map((param) => (
                <tr key={param.name} title={plainText(param.description) || undefined}>
                  <td>{param.name}</td>
                  <td className={param.set ? 'rc-step-param-set' : undefined} title={param.value}>
                    {param.value ? clip(param.value) : <span className="rc-muted">none</span>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ))}
    </div>
  );
}
