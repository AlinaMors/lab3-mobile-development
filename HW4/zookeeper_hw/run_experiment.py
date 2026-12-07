"""Run the actual Docker/ZooKeeper experiments; no synthetic measurements."""
import argparse
import json
import os
import re
import socket
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from zk_lab.data import ROOT, atomic_json, read_pairs, REFERENCE, sha256

SERVERS = {'zk1': 12181, 'zk2': 12182, 'zk3': 12183}
DOCKER = ['docker', 'compose', '--project-directory', str(ROOT)]


def utc():
    return datetime.now(timezone.utc).isoformat()


class Experiment:
    def __init__(self):
        self.base = 'run-' + datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:6]
        self.log_dir = ROOT / 'logs' / self.base
        self.log_dir.mkdir(parents=True)
        self.transcript = self.log_dir / 'commands_output.txt'

    def log(self, msg):
        line = f'[{utc()}] {msg}'
        print(line, flush=True)
        with self.transcript.open('a', encoding='utf-8') as f:
            f.write(line + '\n')

    def command(self, *args, env=None, timeout=120, check=True):
        cmd = DOCKER + list(args)
        self.log('$ ' + subprocess.list2cmdline(cmd))
        try:
            result = subprocess.run(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, encoding='utf-8', errors='replace', timeout=timeout)
            if result.stdout.strip():
                self.log(result.stdout.rstrip())
            self.log(f'exit code: {result.returncode}')
        except subprocess.TimeoutExpired as exc:
            self.log(f'Timeout after {timeout} seconds')
            if check:
                raise
            return None
        if check and result.returncode:
            raise RuntimeError(f'Command failed: {args}')
        return result

    def probe(self, action, value, hosts=None, check=True):
        args = ['exec', '-T', 'tools', 'python', '-m', 'zk_lab.probe', action, value]
        if hosts:
            args += ['--hosts', hosts]
        result = self.command(*args, timeout=18, check=check)
        if result is None or result.returncode:
            return None
        for line in reversed(result.stdout.splitlines()):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                pass
        raise RuntimeError('No JSON returned by probe')

    def role(self, name):
        try:
            with socket.create_connection(('127.0.0.1', SERVERS[name]), timeout=2) as s:
                s.settimeout(2)
                s.sendall(b'srvr')
                output = b''
                while True:
                    chunk = s.recv(4096)
                    if not chunk:
                        break
                    output += chunk
            text = output.decode('utf-8', errors='replace')
            match = re.search(r'Mode:\s*(\w+)', text)
            return (match.group(1) if match else 'not-serving'), text.strip()
        except OSError as exc:
            return 'unreachable', str(exc)

    def wait_roles(self, active, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            current = {name: self.role(name) for name in SERVERS}
            roles = {name: info[0] for name, info in current.items()}
            serving = {name for name, role in roles.items() if role in ('leader', 'follower')}
            if serving == set(active) and (not active or list(roles.values()).count('leader') == 1):
                for name, (role, output) in current.items():
                    self.log(f'{name} srvr: {role}\n{output}')
                return roles
            time.sleep(1)
        raise TimeoutError(f'Unexpected ensemble state: {roles}')

    def ephemeral(self):
        # Use the actual ZooKeeper CLI in a second session; inspect from tools.
        path = '/hw3-ephemeral-' + self.base
        cli_log = self.log_dir / 'zkcli_ephemeral.txt'
        cmd = DOCKER + ['exec', '-T', 'zk1', 'zkCli.sh', '-server', '127.0.0.1:2181']
        self.log('$ ' + subprocess.list2cmdline(cmd))
        with cli_log.open('w', encoding='utf-8') as out:
            process = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE, stdout=out,
                                       stderr=subprocess.STDOUT, text=True, encoding='utf-8')
            try:
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    if 'SyncConnected' in cli_log.read_text(encoding='utf-8', errors='replace'):
                        break
                    if process.poll() is not None:
                        raise RuntimeError('zkCli exited before connecting')
                    time.sleep(0.25)
                else:
                    raise TimeoutError('zkCli did not report SyncConnected')
                command = f'create -e {path} demo'
                self.log('zkCli> ' + command)
                process.stdin.write(command + '\n')
                process.stdin.flush()
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    found = self.probe('exists', path)
                    if found and found['exists'] and found['ephemeral_owner']:
                        before = found
                        break
                    if process.poll() is not None:
                        raise RuntimeError('zkCli exited before creating ephemeral node')
                    time.sleep(0.5)
                else:
                    raise TimeoutError('Ephemeral node not created by zkCli')
                self.log('zkCli> quit')
                process.stdin.write('quit\n')
                process.stdin.flush()
                process.stdin.close()
                if process.wait(timeout=20) != 0:
                    raise RuntimeError('zkCli failed')
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            after = self.probe('exists', path)
            if after and not after['exists']:
                return {'path': path, 'before': before, 'after': after}
            time.sleep(0.5)
        raise TimeoutError('Ephemeral node did not disappear')

    def ensemble(self):
        initial = self.wait_roles(SERVERS)
        for name in SERVERS:
            self.command('exec', '-T', name, 'cat', '/conf/zoo.cfg', '/data/myid')
        self.command('exec', '-T', 'zk1', 'java', '-version')
        path = '/hw3-quorum-' + self.base
        self.probe('write', path)
        # Stop the initial leader deliberately; two surviving members must elect another.
        stopped = next(name for name, role in initial.items() if role == 'leader')
        remaining = [name for name in SERVERS if name != stopped]
        self.command('stop', stopped)
        try:
            after_one = self.wait_roles(remaining)
            second = next(name for name in remaining if after_one[name] == 'leader')
            survivor = next(name for name in remaining if name != second)
            single_host = survivor + ':2181'
            one_write = self.probe('write', path, single_host)
            self.command('stop', second)
            after_two = self.wait_roles([])
            running = self.command('ps', '--status', 'running', '--services').stdout.splitlines()
            if survivor not in running:
                raise AssertionError('The third server must still be running')
            two_write = self.probe('write', path, single_host, check=False)
            if two_write is not None:
                raise AssertionError('Write unexpectedly succeeded without quorum')
            # The same endpoint must work again after the ensemble is restored.
        finally:
            self.command('start', *SERVERS)
        recovered = self.wait_roles(SERVERS)
        recovered_write = self.probe('write', path, single_host)
        ephemeral = self.ephemeral()
        return {'initial': initial, 'stopped_first': stopped, 'after_one': after_one,
                'write_after_one': one_write, 'stopped_second': second, 'survivor': survivor,
                'after_two': after_two, 'write_after_two': False, 'recovered': recovered,
                'write_after_recovery': recovered_write, 'ephemeral': ephemeral}

    def events(self, run_id, name):
        path = ROOT / 'logs' / run_id / f'coordinator-{name}.jsonl'
        if not path.exists():
            return []
        result = []
        for line in path.read_text(encoding='utf-8').splitlines():
            try:
                result.append(json.loads(line))
            except json.JSONDecodeError:
                # The last line can be in flight while the container writes.
                continue
        return result

    def wait_event(self, run_id, name, event, timeout=100):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for e in self.events(run_id, name):
                if e['event'] == 'error':
                    raise RuntimeError(f'Coordinator {name}: {e}')
                if e['event'] == event:
                    return e
            time.sleep(0.15)
        raise TimeoutError(f'{name}: missing event {event}; inspect logs/{run_id}')

    def case(self, fencing, pause_seconds):
        run_id = self.base + ('-fenced' if fencing else '-unfenced')
        run_dir = ROOT / 'logs' / run_id
        run_dir.mkdir()
        env = dict(os.environ, RUN_ID=run_id, FENCING=str(int(fencing)))
        self.log(f'Experiment {run_id}, FENCING={int(fencing)}')
        self.probe('init', run_id)
        paused = False
        try:
            self.command('--profile', 'experiment', 'up', '-d', '--no-deps', '--no-build', '--force-recreate', 'coord-a', env=env)
            first = self.wait_event(run_id, 'A', 'became_leader')
            ready = self.wait_event(run_id, 'A', 'pause_ready')
            self.command('--profile', 'experiment', 'up', '-d', '--no-deps', '--no-build', '--force-recreate', 'coord-b', env=env)
            self.wait_event(run_id, 'B', 'standby')
            pause_begin = time.monotonic()
            self.command('--profile', 'experiment', 'pause', 'coord-a', env=env)
            paused = True
            pause_confirmed = time.monotonic()
            self.log('A paused; its ZooKeeper heartbeats are stopped')
            (run_dir / 'continue-a').touch()
            second = self.wait_event(run_id, 'B', 'became_leader', timeout=90)
            observed = time.monotonic()
            failover = round(observed - pause_confirmed, 3)
            self.log(f'Failover observed {failover} s after pause returned')
            loaded = self.wait_event(run_id, 'B', 'checkpoint_loaded')
            b = self.wait_event(run_id, 'B', 'published', timeout=120)
            before_resume = self.probe('pointer', run_id)
            if before_resume['version'] != 1 or before_resume['pointer']['coordinator'] != 'B':
                raise AssertionError(f'Unexpected backup result: {before_resume}')
            time.sleep(max(0, pause_seconds - (time.monotonic() - pause_confirmed)))
            pause_duration = round(time.monotonic() - pause_confirmed, 3)
            self.command('--profile', 'experiment', 'unpause', 'coord-a', env=env)
            paused = False
            a = self.wait_event(run_id, 'A', 'publication_rejected' if fencing else 'published', timeout=120)
            after_resume = self.probe('pointer', run_id)
            if first['epoch'] != 1 or second['epoch'] != 2 or after_resume['epoch'] != 2:
                raise AssertionError('Unexpected epochs')
            if loaded['next_part'] != ready['next_part'] or loaded['rows'] != ready['rows'] or loaded['next_part'] <= 0:
                raise AssertionError('Backup did not restore the expected checkpoint')
            a_verified = self.wait_event(run_id, 'A', 'verified')
            b_verified = self.wait_event(run_id, 'B', 'verified')
            if a_verified['summary'] != b_verified['summary']:
                raise AssertionError('Coordinator summaries differ')
            if after_resume['version'] != (1 if fencing else 2) or after_resume['pointer']['coordinator'] != ('B' if fencing else 'A'):
                raise AssertionError(f'Incorrect final pointer: {after_resume}')
            if fencing and a.get('error') != 'BadVersionError':
                raise AssertionError('Missing BadVersionError')
            ref = read_pairs(REFERENCE / 'counts_2.csv')
            files = sorted(run_dir.glob('result-*.csv'))
            if len(files) != (1 if fencing else 2) or any(read_pairs(f) != ref for f in files):
                raise AssertionError('Unexpected number or content of published files')
            final_file = run_dir / after_resume['pointer']['file']
            if sha256(final_file) != after_resume['pointer']['sha256']:
                raise AssertionError('Result hash mismatch')
            for name in ('A', 'B'):
                ev = self.events(run_id, name)
                if sum(e['event'] == 'published' for e in ev) != (0 if fencing and name == 'A' else 1):
                    raise AssertionError('Unexpected publication count')
            evidence = {'run_id': run_id, 'fencing': fencing, 'pause_seconds': pause_duration,
                        'pause_command_seconds': round(pause_confirmed - pause_begin, 3),
                        'failover_observed_seconds': failover, 'poll_interval_seconds': 0.15,
                        'first_leader': first, 'second_leader': second, 'restored_checkpoint': loaded,
                        'backup_publication': b, 'old_leader_publication': a,
                        'before_resume': before_resume, 'after_resume': after_resume,
                        'summary': a_verified['summary'], 'all_pairs_equal': True,
                        'published_files': [f.name for f in files]}
            atomic_json(run_dir / 'evidence.json', evidence)
            return evidence
        finally:
            if paused:
                self.command('--profile', 'experiment', 'unpause', 'coord-a', env=env, check=False)
            self.command('--profile', 'experiment', 'logs', '--no-color', 'coord-a', 'coord-b', env=env, check=False)
            self.command('--profile', 'experiment', 'stop', 'coord-a', 'coord-b', env=env, check=False)

    def run(self, pause_seconds):
        self.command('version')
        self.command('--profile', 'experiment', 'config')
        self.command('up', '-d', '--build', *SERVERS, 'tools', timeout=900)
        ensemble = self.ensemble()
        atomic_json(self.log_dir / 'ensemble.json', ensemble)
        cases = [self.case(False, pause_seconds), self.case(True, pause_seconds)]
        self.command('ps', '-a')
        self.command('logs', '--no-color', *SERVERS)
        evidence = {'complete': True, 'ensemble': ensemble, 'experiments': cases}
        atomic_json(self.log_dir / 'verification.json', evidence)
        self.log('SUCCESS: ' + str(self.log_dir))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--pause-seconds', type=float, default=40)
    args = parser.parse_args()
    if args.pause_seconds < 20:
        parser.error('Pause must allow the 10-second session to expire and backup to finish')
    experiment = Experiment()
    try:
        experiment.run(args.pause_seconds)
    except Exception as exc:
        experiment.log(f'FAILED: {type(exc).__name__}: {exc}')
        raise
