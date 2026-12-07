import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from kazoo.exceptions import BadVersionError, KazooException

from zk_lab.coordination import (connected, namespace, acquire, read, checkpoint,
                                 ResultReceiver)
from zk_lab.data import (ROOT, manifest, empty_state, calculate_part, save_checkpoint,
                         read_checkpoint, verify, write_result)


def main():
    name = os.environ['COORDINATOR']
    run_id = os.environ['RUN_ID']
    fencing = os.getenv('FENCING') == '1'
    gate = os.getenv('PAUSE_GATE') == '1'
    delay = float(os.getenv('PART_DELAY', '0.5'))
    root = namespace(run_id)
    run_dir = ROOT / 'logs' / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    logfile = run_dir / f'coordinator-{name}.jsonl'

    def log(event, **details):
        record = {'time': datetime.now(timezone.utc).isoformat(), 'event': event,
                  'coordinator': name, 'fencing': fencing, **details}
        line = json.dumps(record, ensure_ascii=False)
        with logfile.open('a', encoding='utf-8') as f:
            f.write(line + '\n')
        print(line, flush=True)

    try:
        m = manifest()
        log('starting', session_timeout_seconds=10, parts=len(m['parts']))
        with connected() as election:
            announced_wait = False
            while True:
                status, epoch = acquire(election, root, name)
                if status == 'completed':
                    log('already_completed')
                    return
                if status == 'leader':
                    log('became_leader', epoch=epoch, message='стал лидером')
                    break
                if not announced_wait:
                    log('standby', message='ожидает лидера')
                    announced_wait = True
                time.sleep(0.2)

            election.sync(root)
            pointer, _ = read(election, root + '/checkpoint')
            if pointer is None:
                state = empty_state()
            else:
                state = read_checkpoint(run_dir / pointer['file'], pointer['sha256'], m['source_sha256'])
                if state['next_part'] != pointer['next_part']:
                    raise ValueError('Checkpoint pointer mismatch')
            log('checkpoint_loaded', next_part=state['next_part'], rows=state['rows'],
                message='продолжил с чекпоинта' if pointer else 'начал с нуля')

            # A separate storage session makes it possible to submit a delayed write
            # even after the session that held the leadership has expired.
            with connected() as storage:
                checkpoint_allowed = True
                for part in m['parts'][state['next_part']:]:
                    calculate_part(state, part)
                    next_part = state['next_part']
                    if checkpoint_allowed:
                        relative = f'checkpoints/{name}-e{epoch}-p{next_part:02d}.json'
                        digest = save_checkpoint(run_dir / relative, state, m['source_sha256'])
                        try:
                            checkpoint(storage, root, epoch, {'file': relative, 'sha256': digest,
                                                               'next_part': next_part, 'epoch': epoch})
                            log('checkpoint_saved', next_part=next_part, rows=state['rows'], epoch=epoch)
                        except (BadVersionError, KazooException) as exc:
                            # Only the deliberately resumed old leader may continue locally
                            # after losing the right to publish shared checkpoints.
                            if not gate or next_part <= 3:
                                raise
                            checkpoint_allowed = False
                            log('checkpoint_rejected', error=type(exc).__name__, epoch=epoch)
                    if gate and next_part == 3:
                        log('pause_ready', next_part=next_part, rows=state['rows'])
                        deadline = time.monotonic() + 180
                        while not (run_dir / 'continue-a').exists():
                            if time.monotonic() > deadline:
                                raise TimeoutError('No resume gate; use run_experiment.py')
                            time.sleep(0.05)
                    time.sleep(delay)

            actual = verify(state)
            log('verified', summary=actual, all_pairs_equal=True)
            relative = f'result-{name}-e{epoch}.csv'
            result_path = run_dir / relative
            digest = write_result(result_path, state)
            result = {'coordinator': name, 'epoch': epoch, 'file': relative,
                      'sha256': digest, 'summary': actual}
            # Always present the original epoch, not the current epoch read after resume.
            with connected() as receiver_connection:
                receiver = ResultReceiver(receiver_connection, root, fencing)
                try:
                    version = receiver.publish(epoch, result)
                except BadVersionError:
                    result_path.unlink()
                    log('publication_rejected', epoch=epoch, error='BadVersionError',
                        message='запись отклонена: устаревшая эпоха')
                else:
                    log('published', epoch=epoch, result_version=version, result=result,
                        message='записал результат')
    except Exception as exc:
        log('error', error=type(exc).__name__, detail=str(exc))
        raise


if __name__ == '__main__':
    main()
