#!/usr/bin/env python3
"""Isolated before/after Kafka -> MySQL reliability and backlog throughput tests."""
import argparse
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--baseline', default='bc6c8ff080f2753adfd6daf091aa8bc9ac532983', help='Git revision containing the old implementation')
p.add_argument('--messages', type=int, default=50000)
p.add_argument('--rounds', type=int, default=3)
p.add_argument('--partitions', type=int, default=3)
p.add_argument('--timeout', type=int, default=180)
p.add_argument('--mysql-port', type=int, default=13306)
p.add_argument('--kafka-port', type=int, default=19092)
p.add_argument('--throughput-only', action='store_true', help='Run normal backlog throughput only; no outages, replay or crashes')
p.add_argument('--keep', action='store_true', help='Keep isolated Docker services for inspection')
p.add_argument('--output', type=Path)
a = p.parse_args()
if min(a.messages, a.rounds, a.partitions, a.timeout) <= 0:
    p.error('messages, rounds, partitions and timeout must be positive')
out = a.output.resolve() if a.output else Path(tempfile.mkdtemp(prefix='danmaku-comparison-'))
out.mkdir(parents=True, exist_ok=True)
project = 'dmtest' + str(os.getpid()) + str(int(time.time()))
env = dict(os.environ, TEST_MYSQL_PORT=str(a.mysql_port), TEST_KAFKA_PORT=str(a.kafka_port))
compose = ['docker', 'compose', '-p', project, '-f', str(ROOT/'scripts/persistence-test/compose.yaml')]
workers = []
results = []
binaries = {}
started = False

def run(cmd, **kwargs):
    return subprocess.run([str(x) for x in cmd], check=True, text=True, **kwargs)

def dc(*args, **kwargs):
    return run(compose + list(args), env=env, **kwargs)

def args(version, mode, case='', group='', n=None):
    return [binaries[version], '-mode', mode, '-broker', f'127.0.0.1:{a.kafka_port}',
            '-mysql-port', str(a.mysql_port), '-database', case, '-topic', case,
            '-group', group or case, '-n', str(a.messages if n is None else n),
            '-partitions', str(a.partitions)]

def call(version, mode, case='', group='', n=None):
    output = run(args(version, mode, case, group, n), capture_output=True, timeout=max(a.timeout, 30)).stdout.strip()
    if mode == 'load':
        counts = json.loads(output)
        (out/f'{case}-partitions.json').write_text(json.dumps(counts, indent=2))
        print(f'  Partition counts: {counts}', flush=True)
    return output


def wait_until(fn, timeout, label):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if fn(): return
        except (subprocess.SubprocessError, ValueError):
            pass
        time.sleep(1)
    raise TimeoutError(label)

def ready_mysql():
    dc('exec', '-T', 'mysql', 'mysql', '-uroot', '-ptest-only-password', '-e', 'SELECT 1', capture_output=True)
    return True

def prepare(version, case):
    dc('exec', '-T', 'mysql', 'mysql', '-uroot', '-ptest-only-password', '-e',
       f'CREATE DATABASE `{case}` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin', capture_output=True)
    call(version, 'prepare', case)

def worker(version, case, suffix=''):
    path = out/f'{case}{suffix}.log'
    log = path.open('w')
    proc = subprocess.Popen([str(x) for x in args(version, 'worker', case, case+suffix)], stdout=log, stderr=subprocess.STDOUT)
    workers.append((proc, log))
    wait_until(lambda: proc.poll() is not None or 'WORKER_READY' in path.read_text(), 30, 'worker startup')
    if proc.poll() is not None: raise RuntimeError(f'worker failed; inspect {path}')
    return proc

def stop(proc, kill=False):
    if proc.poll() is None:
        proc.kill() if kill else proc.terminate()
        try: proc.wait(timeout=20)
        except subprocess.TimeoutExpired: proc.kill();proc.wait()

def verify(version, case):
    return json.loads(call(version, 'verify', case))

def settle(version, case, proc, group=None, allow_missing=False):
    start = time.monotonic()
    completed = False
    while time.monotonic()-start < a.timeout:
        if proc.poll() is not None: break
        try:
            count = int(call(version, 'count', case))
            lag = int(call(version, 'lag', case, group or case))
            if lag == 0 and (allow_missing or count >= a.messages):
                # Old implementation marks before its 2-second flush: allow the buffer to drain.
                time.sleep(3)
                completed = proc.poll() is None
                break
        except (subprocess.SubprocessError, ValueError): pass
        time.sleep(1)
    return completed

def wait_persisted(version, case, proc):
    """Count committed rows only; offset convergence is checked outside the timer.

    Polling adds query/process latency plus up to 250ms between observations.
    Full identity verification later rejects missing or duplicate records.
    """
    deadline = time.monotonic() + a.timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        count = int(call(version, 'count', case))
        if count >= a.messages:
            return True
        time.sleep(0.25)
    return False


def scenario(version, name, trial):
    case = f'{version}_{name}_{trial}'
    print(f'[{version}] {name} round {trial}', flush=True)
    prepare(version, case)
    proc = None
    started_at = time.monotonic()
    try:
        if name == 'outage':
            call(version, 'load', case, n=0)
            proc = worker(version, case)
            time.sleep(5)
            dc('stop', 'mysql', capture_output=True)
            try:
                call(version, 'load', case)
                time.sleep(10)  # Exceeds old handler's three DB retries.
            finally:
                dc('start', 'mysql', capture_output=True)
                wait_until(ready_mysql, 90, 'MySQL recovery')
        elif name == 'crash':
            call(version, 'load', case, n=0)
            proc = worker(version, case)
            time.sleep(5)
            dc('pause', 'mysql', capture_output=True)
            try:
                call(version, 'load', case)
                time.sleep(3)  # DB write blocked; old consumer can still auto-commit in-memory records.
                stop(proc, kill=True)
            finally:
                dc('unpause', 'mysql', capture_output=True)
            proc = worker(version, case)
        else:
            call(version, 'load', case)
            started_at = time.monotonic()  # Exclude preload from backlog-drain timing.
            proc = worker(version, case)
        rows_at_kill = 0 if name == 'crash' else None
        if name == 'throughput':
            persisted = wait_persisted(version, case, proc)
            elapsed = time.monotonic()-started_at
            complete = persisted and settle(version, case, proc)
        else:
            complete = settle(version, case, proc, allow_missing=name in ('outage','crash'))
            elapsed = time.monotonic()-started_at
        before = verify(version, case)
        stop(proc)
        if name == 'replay' and complete:
            proc = worker(version, case, '_replay')  # New group replays the exact same Kafka records.
            complete = settle(version, case, proc, case+'_replay')
        stats = verify(version, case)
        lag = int(call(version, 'lag', case, case+'_replay' if name=='replay' and complete else case))
        result = dict(version=version, scenario=name, trial=trial, completed=complete,
                      elapsed_seconds=round(elapsed,3), lag=lag, **stats)
        result['pass'] = complete and stats['missing']==stats['unexpected']==0 and (name != 'throughput' or stats['duplicates']==0)
        if name == 'throughput':
            result['unique_rows_per_second'] = round(stats['unique']/elapsed,2)
        if name == 'replay': result['before_replay'] = before
        if name == 'crash':
            result['rows_at_kill'] = rows_at_kill
            result['injection_effective'] = rows_at_kill < a.messages
            if not result['injection_effective']: result['pass'] = False
        if proc.poll() not in (None,0): result['worker_exit'] = proc.returncode
        results.append(result)
        print(json.dumps(result, ensure_ascii=False), flush=True)
    finally:
        if proc is not None: stop(proc)

def report(error=None):
    payload = dict(parameters=vars(a)|{'output':str(out)}, baseline_commit=baseline_sha,
                   results=results, error=error,
                   metric='Throughput: preloaded Kafka backlog to committed MySQL target count, including worker startup and count polling; excludes preload, offset wait and 3s settle. Not steady-state saturation QPS.')
    (out/'results.json').write_text(json.dumps(payload,ensure_ascii=False,indent=2,default=str))
    lines = ['# Persistence comparison', '', f'Baseline: `{baseline_sha}`; current: working-tree snapshot.', '',
             'Throughput measures consumer start to observing the committed MySQL target row count. Includes startup and count polling (250ms interval plus query/process time); excludes preload, offset wait, 3s settle and final verification. It is NOT steady-state maximum QPS.', '',
             '| Version | Scenario | Trial | Complete | Rows | Missing | Duplicates | Lag | Rows/s | Pass |',
             '|---|---|---:|---|---:|---:|---:|---:|---:|---|']
    for r in results:
        lines.append(f"| {r['version']} | {r['scenario']} | {r['trial']} | {r['completed']} | {r['rows']} | {r['missing']} | {r['duplicates']} | {r['lag']} | {r.get('unique_rows_per_second','—')} | {r['pass']} |")
    for v in ('before','after'):
        rates=[r['unique_rows_per_second'] for r in results if r['version']==v and r['scenario']=='throughput' and r['pass']]
        if rates: lines.extend(['',f'{v} median drain rate: {statistics.median(rates):.2f} unique rows/s.'])
    lines.extend(['','Crash scenario pauses MySQL, loads records, waits 3s, SIGKILLs the consumer, unpauses MySQL and restarts the same group. It tests crash during blocked DB writes, not the post-commit/pre-offset window.',
                  'Both versions use the same harness, batch size 1000, pool size 8 and input data. Historical destructive InitDB is deliberately bypassed; schemas are separately migrated.',
                  'Single-broker Kafka tests do not measure replication durability. ACK/retransmission, broker loss and rebalance are not covered by this script.'])
    if error: lines.extend(['',f'RUN ERROR: {error}'])
    (out/'report.md').write_text('\n'.join(lines)+'\n')

baseline_sha = ''
exit_code = 0
try:
    run(['docker','info'],capture_output=True)
    baseline_sha=run(['git','rev-parse',a.baseline],cwd=ROOT,capture_output=True).stdout.strip()
    old_source=run(['git','show',f'{baseline_sha}:internal/consumer/handler.go'],cwd=ROOT,capture_output=True).stdout
    if 'msgChan' not in old_source: raise RuntimeError('--baseline must identify the original shared-channel consumer implementation')
    for version in ('before','after'):
        dest=out/version
        if dest.exists(): raise RuntimeError(f'output snapshot already exists: {dest}')
        if version=='before':
            archive=out/'baseline.tar'
            with archive.open('wb') as f: run(['git','archive',baseline_sha],cwd=ROOT,stdout=f)
            dest.mkdir()
            with tarfile.open(archive) as tar: tar.extractall(dest)
        else:
            dest.mkdir()
            # Copy only build inputs; never recursively copy output directories or secrets.
            for item in ('go.mod','go.sum','internal'):
                src=ROOT/item
                if src.is_dir(): shutil.copytree(src,dest/item)
                else: shutil.copy2(src,dest/item)
        target=dest/'cmd/persistence-harness';target.mkdir(parents=True,exist_ok=True)
        shutil.copy2(ROOT/'scripts/persistence-test/harness.go',target/'main.go')
        binary=out/f'{version}-harness';binaries[version]=binary
        run(['go','build','-buildvcs=false','-o',binary,'./cmd/persistence-harness'],cwd=dest)
    (out/'working-tree.diff').write_text(run(['git','diff'],cwd=ROOT,capture_output=True).stdout)
    started=True
    dc('up','-d')
    images = dc('images',capture_output=True).stdout
    (out/'images.txt').write_text(images)
    wait_until(ready_mysql,180,'MySQL startup')
    wait_until(lambda: call('after','probe')=='',180,'Kafka startup')
    print('Checking MySQL replay, cancellation and database error handling...', flush=True)
    dc('exec', '-T', 'mysql', 'mysql', '-uroot', '-ptest-only-password', '-e',
       'CREATE DATABASE persistence_preflight CHARACTER SET utf8mb4 COLLATE utf8mb4_bin', capture_output=True)
    test_env = dict(os.environ, DANMAKU_TEST_MYSQL_DSN=(
        f'root:test-only-password@tcp(127.0.0.1:{a.mysql_port})/persistence_preflight'
        '?charset=utf8mb4&parseTime=True&loc=UTC&timeout=3s&readTimeout=15s&writeTimeout=15s'))
    with (out/'mysql-integration.log').open('w') as log:
        run(['go','test','-buildvcs=false','-count=1','-v','./internal/repo'],
            cwd=out/'after', env=test_env, stdout=log, stderr=subprocess.STDOUT, timeout=120)
    # Alternate execution order to reduce systematic warm-cache/order bias.
    for trial in range(1,a.rounds+1):
        for version in (('before','after') if trial%2 else ('after','before')):
            scenario(version,'throughput',trial)
    if not a.throughput_only:
        for name in ('outage','replay','crash'):
            for version in ('before','after'): scenario(version,name,1)
    if any(not r['pass'] for r in results if r['version']=='after'): exit_code=2
except Exception as exc:
    exit_code=1
    print(f'ERROR: {exc}',file=sys.stderr)
    report(str(exc))
finally:
    for proc,log in workers: stop(proc);log.close()
    if started:
        try:
            logs=dc('logs','--no-color',capture_output=True)
            (out/'infrastructure.log').write_text(logs.stdout+logs.stderr)
        except Exception: pass
        if not a.keep:
            try: dc('down','-v','--remove-orphans')
            except Exception as exc: print(f'Cleanup failed: {exc}',file=sys.stderr)
    if not (out/'results.json').exists(): report()
    print(f'Results: {out}/report.md',flush=True)
    if a.keep: print('Cleanup command: '+' '.join(compose+['down','-v','--remove-orphans']))
sys.exit(exit_code)
