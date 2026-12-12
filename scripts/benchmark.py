"""Reproducible benchmark of the current application; loopback mock only, no live hospital writes."""
import argparse
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import signal
import socket
import subprocess
import sys
import time

import httpx
from fastapi import FastAPI, HTTPException
import uvicorn

PROJECT = Path(__file__).resolve().parents[1]
OUT = PROJECT / 'artifacts' / 'benchmarks'
sys.path.insert(0, str(PROJECT))


def percentile(values, percent):
    """Compute a nearest-rank percentile; upload raw values are retained for small-sample context."""
    return sorted(values)[max(0, math.ceil(len(values) * percent / 100) - 1)] if values else None


def usage():
    """Read this process peak RSS and CPU, accounting for macOS bytes versus Linux KiB."""
    value = resource.getrusage(resource.RUSAGE_SELF)
    return {'rss_peak_mib': value.ru_maxrss / (1024 ** 2 if platform.system() == 'Darwin' else 1024),
            'cpu_seconds': value.ru_utime + value.ru_stime}


def run_mock(port):
    """Serve an isolated in-memory directory; it has no route to the real hospital API."""
    app = FastAPI()
    state = {'records': {}, 'attempts': {}, 'active': 0, 'peak': 0, 'create_calls': 0,
             'patch_calls': 0, 'get_calls': 0, 'delay': 0.1, 'admin_delay': 0.005, 'retry': False}

    @asynccontextmanager
    async def work(delay):
        """Count overlapping mock calls while asynchronously simulating upstream delay."""
        state['active'] += 1
        state['peak'] = max(state['peak'], state['active'])
        try:
            await asyncio.sleep(delay)
            yield
        finally:
            state['active'] -= 1

    @app.get('/health')
    async def health():
        """Allow bounded startup checks for the mock process."""
        return {'status': 'OK'}

    @app.post('/__bench/reset')
    async def reset(config: dict):
        """Reset settled synthetic state and apply the next trial's delay configuration."""
        if state['active']:
            raise HTTPException(409, 'Previous mock requests still active')
        state.update(records={}, attempts={}, active=0, peak=0, create_calls=0, patch_calls=0,
                     get_calls=0, delay=config['delay'], admin_delay=config['admin_delay'], retry=config['retry'])
        return {'reset': True}

    @app.get('/__bench/stats')
    async def stats():
        """Expose call counts and overlap without exporting mock records."""
        return {key: value for key, value in state.items() if key not in {'records', 'attempts'}}

    @app.post('/hospitals/')
    async def create(data: dict):
        """Create one synthetic inactive record with a distinct ID after a controlled delay."""
        if not str(data.get('name', '')).startswith('PARIBUS-CAPACITY-'):
            raise HTTPException(422, 'Only benchmark data is allowed')
        state['create_calls'] += 1
        async with work(state['delay']):
            record = {**data, 'id': len(state['records']) + 1, 'active': False}
            state['records'][record['id']] = record
            return record

    @app.patch('/hospitals/batch/{batch_id}/activate')
    async def activate(batch_id: str):
        """Activate mock records or simulate the configured transient activation failure."""
        state['patch_calls'] += 1
        state['attempts'][batch_id] = state['attempts'].get(batch_id, 0) + 1
        async with work(state['admin_delay']):
            if state['retry'] and state['attempts'][batch_id] == 1:
                raise HTTPException(503, 'Synthetic temporary activation failure')
            records = [r for r in state['records'].values() if r['creation_batch_id'] == batch_id]
            if not records:
                raise HTTPException(404)
            if any(r['active'] for r in records):
                raise HTTPException(400, 'Already active')
            for record in records:
                record['active'] = True
            return {'activated_count': len(records)}

    @app.get('/hospitals/batch/{batch_id}')
    async def batch(batch_id: str):
        """Provide batch state for activation reconciliation in optional fault checks."""
        state['get_calls'] += 1
        async with work(state['admin_delay']):
            records = [r for r in state['records'].values() if r['creation_batch_id'] == batch_id]
            if not records:
                raise HTTPException(404)
            return records

    uvicorn.run(app, host='127.0.0.1', port=port, log_level='warning', access_log=False)


def run_service(port, mock_port):
    """Launch the current app with unchanged default limits and a loopback upstream URL."""
    from app import upload_limits
    from app.main import create_app
    from app.upstream import Settings

    assert upload_limits.MAX_ACTIVE_UPLOADS == 5 and upload_limits.MAX_ACTIVE_VALIDATIONS == 20
    assert Settings().concurrency == 20
    app = create_app(Settings(base_url=f'http://127.0.0.1:{mock_port}', timeout_seconds=60))

    @app.get('/__bench/metrics', include_in_schema=False)
    async def metrics():
        """Expose process metrics only in this disposable benchmark instance."""
        middleware = app.middleware_stack
        active = None
        while middleware is not None:
            if isinstance(middleware, upload_limits.UploadAdmissionMiddleware) and middleware.path == '/hospitals/bulk':
                active = middleware.active_uploads
                break
            middleware = getattr(middleware, 'app', None)
        return {**usage(), 'active_uploads': active, 'admission_limit': 5,
                'upstream_url': str(app.state.hospital_api.client.base_url), 'outgoing_limit': 20, 'running_jobs': len(app.state.jobs.tasks)}

    uvicorn.run(app, host='127.0.0.1', port=port, workers=1, log_level='info', access_log=False,
                timeout_graceful_shutdown=5)


def free_port():
    """Request an available loopback port for an isolated subprocess."""
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def spawn(mode, port, **options):
    """Start only a local mock or worker, bypassing proxies for loopback and recording logs."""
    command = [sys.executable, '-B', str(Path(__file__).resolve()), '--mode', mode, '--port', str(port)]
    for key, value in options.items():
        command.extend(['--' + key.replace('_', '-'), str(value)])
    env = os.environ.copy()
    env['NO_PROXY'] = env['no_proxy'] = '127.0.0.1,localhost,::1'
    OUT.mkdir(parents=True, exist_ok=True)
    log = (OUT / f'{mode}-{port}.log').open('w')
    process = subprocess.Popen(command, cwd=PROJECT, env=env, stdout=log, stderr=subprocess.STDOUT)
    log.close()
    return process


def stop(process):
    """Reap each owned process, escalating only if graceful termination exceeds eight seconds."""
    if process is None:
        return True
    if process.poll() is not None:
        return process.returncode == 0
    process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=8)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=3)
    return process.returncode == 0


async def ready(client, process):
    """Bound readiness waiting and surface premature subprocess exits."""
    for _ in range(100):
        if process.poll() is not None:
            raise RuntimeError('Benchmark subprocess exited; inspect its log')
        try:
            if (await client.get('/health', timeout=1)).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.1)
    raise RuntimeError('Benchmark subprocess did not become ready')


def csv_content(large, rows=20):
    """Generate synthetic CSV rows; optional padding exercises the existing file-size limit."""
    from app.csv_upload import MAX_FILE_BYTES
    header = b'name,address,phone,extra\n'
    bases = [f'PARIBUS-CAPACITY-{i},Synthetic Road,+000{i},'.encode() for i in range(rows)]
    padding = MAX_FILE_BYTES - len(header) - sum(len(value) + 1 for value in bases) if large else 0
    each, remainder = divmod(padding, rows)
    return header + b''.join(value + b'x' * (each + (i < remainder)) + b'\n' for i, value in enumerate(bases))


async def one_case(case, mock_client, mock_port):
    """Measure complete uploads and independent probes in a fresh app worker."""
    (await mock_client.post('/__bench/reset', json={
        'delay': case['create_delay_seconds'], 'admin_delay': case['admin_delay_seconds'],
        'retry': case.get('retry', False),
    })).raise_for_status()
    port = free_port()
    outgoing = 20
    process = spawn('service', port, mock_port=mock_port)
    limits = httpx.Limits(max_connections=case['uploads'] + 8, max_keepalive_connections=case['uploads'] + 8)
    try:
        async with httpx.AsyncClient(base_url=f'http://127.0.0.1:{port}', timeout=600, limits=limits, trust_env=False) as client:
            await ready(client, process)
            # Warm parser/models and the outgoing pool; exclude this batch from measured counters.
            (await mock_client.post('/__bench/reset', json={'delay': .01, 'admin_delay': .01, 'retry': False})).raise_for_status()
            warm = await client.post('/hospitals/bulk', files={'file': ('warm.csv', csv_content(False), 'text/csv')})
            warm.raise_for_status()
            assert warm.json()['processed_hospitals'] == 20 and warm.json()['batch_activated'] is True
            polling_url = f"/hospitals/bulk/{warm.json()['batch_id']}"
            (await mock_client.post('/__bench/reset', json={'delay': case['create_delay_seconds'],
                'admin_delay': case['admin_delay_seconds'], 'retry': False})).raise_for_status()
            before = (await client.get('/__bench/metrics')).json()
            assert before['upstream_url'] == f'http://127.0.0.1:{mock_port}/'
            assert before['outgoing_limit'] == outgoing
            rows = case.get('rows', 20)
            payload = csv_content(case.get('large', False), rows)
            done = asyncio.Event()
            health_times, monitoring_errors, active = [], [], []
            validation_times, polling_times = [], []

            async def monitor():
                """Check health, CSV validation, polling and worker memory throughout the upload burst."""
                while not done.is_set():
                    tick = time.perf_counter()
                    try:
                        response = await client.get('/health', timeout=2)
                        health_times.append(time.perf_counter() - tick)
                        response.raise_for_status()
                        tick = time.perf_counter()
                        validated = await client.post('/hospitals/bulk/validate', files={'file': ('probe.csv', csv_content(False), 'text/csv')}, timeout=2)
                        validated.raise_for_status()
                        assert validated.json()['valid'] and validated.json()['total_hospitals'] == 20
                        validation_times.append(time.perf_counter() - tick)
                        tick = time.perf_counter()
                        polled = await client.get(polling_url, timeout=2)
                        polled.raise_for_status()
                        assert polled.headers['Cache-Control'] == 'no-store' and polled.json()['status'] == 'succeeded'
                        polling_times.append(time.perf_counter() - tick)
                        sample = (await client.get('/__bench/metrics', timeout=2)).json()
                        active.append(sample['active_uploads'])
                        if sample['rss_peak_mib'] > 512:
                            raise RuntimeError('Safety stop: benchmark service exceeded 512 MiB peak RSS')
                    except httpx.HTTPError as exc:
                        monitoring_errors.append(str(exc))
                    try:
                        await asyncio.wait_for(done.wait(), timeout=0.2)
                    except TimeoutError:
                        pass

            async def upload(index):
                """Validate the complete activated report before accepting its end-to-end duration."""
                started = time.perf_counter()
                try:
                    response = await client.post('/hospitals/bulk', files={'file': ('capacity.csv', payload, 'text/csv')})
                    elapsed = time.perf_counter() - started
                    valid = False
                    batch_id = None
                    if response.status_code == 200:
                        body = response.json()
                        valid = (body['total_hospitals'] == body['processed_hospitals'] == rows
                                 and body['failed_hospitals'] == body['unknown_hospitals'] == 0
                                 and body['batch_activated'] is True
                                 and len(body['hospitals']) == len({r['hospital_id'] for r in body['hospitals']}) == rows
                                 and all(r['status'] == 'created_and_activated' and r['row'] == i+1 for i,r in enumerate(body['hospitals'])))
                        batch_id = body['batch_id']
                    return {'index': index, 'status': response.status_code, 'seconds': elapsed,
                            'valid': valid, 'batch_id': batch_id}
                except Exception as exc:
                    return {'index': index, 'status': 'exception', 'seconds': time.perf_counter()-started, 'error': str(exc)}

            started = time.perf_counter()
            watcher = asyncio.create_task(monitor())
            load = asyncio.gather(*(upload(i) for i in range(case['uploads'])))
            try:
                completed, _ = await asyncio.wait([load, watcher], return_when=asyncio.FIRST_COMPLETED)
                if watcher in completed:
                    watcher.result()
                    raise RuntimeError('Monitor stopped before load completed')
                results = await load
            finally:
                done.set()
                if not load.done():
                    load.cancel()
                    await asyncio.gather(load, return_exceptions=True)
                await watcher
            wall = time.perf_counter() - started
            after = (await client.get('/__bench/metrics')).json()
            backend = (await mock_client.get('/__bench/stats')).json()
            accepted = [row for row in results if row['status'] == 200]
            rejected = [row for row in results if row['status'] == 503]
            valid = (all(row['valid'] for row in accepted)
                     and len({row['batch_id'] for row in accepted}) == len(accepted)
                     and len(accepted) == min(case['uploads'], case['admission'])
                     and len(accepted) + len(rejected) == len(results)
                     and backend['create_calls'] == rows * len(accepted)
                     and backend['peak'] == outgoing and not monitoring_errors and after['active_uploads'] == 0
                     and after['running_jobs'] == 0 and backend['active'] == 0
                     and backend['patch_calls'] == case['uploads'] and backend['get_calls'] == 0)
            elapsed = [row['seconds'] for row in accepted]
            return {**case, 'rows_per_upload': rows, 'passed': valid, 'accepted': len(accepted), 'rejected': len(rejected),
                    'csv_bytes': len(payload), 'wall_seconds': wall,
                    'upload_median_seconds': percentile(elapsed, 50),
                    'upload_p95_seconds': percentile(elapsed, 95), 'upload_max_seconds': max(elapsed, default=0),
                    'rejection_max_seconds': max((row['seconds'] for row in rejected), default=0),
                    'health_p95_ms': 1000 * percentile(health_times, 95), 'health_max_ms': 1000 * max(health_times),
                    'health_samples': len(health_times),
                    'validation_p95_ms': 1000 * percentile(validation_times, 95), 'validation_max_ms': 1000 * max(validation_times),
                    'validation_samples': len(validation_times), 'polling_p95_ms': 1000 * percentile(polling_times, 95),
                    'polling_max_ms': 1000 * max(polling_times), 'polling_samples': len(polling_times),
                    'raw_probe_seconds': dict(health=health_times, validation=validation_times, polling=polling_times), 'monitoring_errors': monitoring_errors,
                    'observed_peak_active_uploads': max(active, default=0),
                    'baseline_rss_peak_mib': before['rss_peak_mib'], 'rss_peak_mib': after['rss_peak_mib'],
                    'rss_peak_growth_mib': after['rss_peak_mib'] - before['rss_peak_mib'],
                    'worker_cpu_percent_one_core': 100 * (after['cpu_seconds']-before['cpu_seconds'])/wall,
                    'mock_stats': backend, 'requests': results}
    finally:
        assert stop(process), 'Application worker did not stop gracefully'


def source_hashes():
    """Fingerprint the exact runtime and harness; documentation may be edited independently."""
    paths = [*PROJECT.glob('app/*.py'), PROJECT/'scripts/benchmark.py', PROJECT/'requirements.txt']
    return {str(path.relative_to(PROJECT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}



async def benchmark(args):
    """Alternate one/five-upload trials, checkpoint raw evidence, and always stop the mock."""
    output = Path(args.output).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    before = source_hashes()
    report = dict(started_utc=datetime.now(timezone.utc).isoformat(), cases=[], source_hashes=before,
                  configuration=dict(workers=1, bulk_slots=5, validation_slots=20, upstream_slots=20),
                  environment=dict(system=platform.system(), release=platform.release(), machine=platform.machine(),
                                   python=platform.python_version(), logical_cpus=os.cpu_count()),
                  method='Fresh single-worker process per burst; separate loopback mock process. '
                         'One unmeasured twenty-row warm-up primes the parser, models and upstream connections. '
                         'Measured synchronous uploads each contain twenty rows; full client durations include activation '
                         'and semaphore waiting. Health, twenty-row validation, and polling a retained twenty-row terminal '
                         'report are probed about every 200ms using spare HTTP connections. RSS is the application worker '
                         'lifetime high-water mark; mock and driver memory are excluded. CPU percent uses one-core units.',
                  limitations=['Development-Mac bursts, not hosted capacity or sustained-load guarantees.',
                               'Controlled delays approximate past upstream observations; no real quotas or cold starts modeled.',
                               'Three trials per level do not establish reliable upload tail percentiles; raw timings retained.',
                               'Small CSVs, warm worker, and few retained jobs; not maximum-file or maximum-history memory usage.'],
                  live_hospital_writes=0)
    mock = None
    try:
        port = free_port()
        mock = spawn('mock', port)
        async with httpx.AsyncClient(base_url=f'http://127.0.0.1:{port}', trust_env=False, timeout=5) as client:
            await ready(client, mock)
            for trial in range(1, args.trials + 1):
                for uploads in (1, 5):
                    case = dict(name=f'uploads-{uploads}-trial-{trial}', trial=trial, uploads=uploads,
                                admission=5, rows=20, create_delay_seconds=args.create_delay,
                                admin_delay_seconds=args.admin_delay)
                    print(json.dumps(dict(event='started', **case)), flush=True)
                    result = await one_case(case, client, port)
                    report['cases'].append(result)
                    output.write_text(json.dumps(report, indent=2)+'\n')
                    print(json.dumps({k:v for k,v in result.items() if k not in {'raw_probe_seconds','requests','mock_stats'}}), flush=True)
                    assert result['passed'], f"Failed case: {case['name']}"
    except BaseException as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'
        raise
    finally:
        report['mock_stopped_gracefully'] = stop(mock)
        report['application_files_unchanged_during_measurement'] = source_hashes() == before
        report['finished_utc'] = datetime.now(timezone.utc).isoformat()
        report['passed'] = (not report.get('error') and len(report['cases']) == args.trials * 2
                            and report['mock_stopped_gracefully'] and report['application_files_unchanged_during_measurement'])
        output.write_text(json.dumps(report, indent=2)+'\n')
    assert report['passed']
    print(f'Passed; results saved to {output}', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['benchmark', 'mock', 'service'], default='benchmark', help=argparse.SUPPRESS)
    parser.add_argument('--port', type=int, help=argparse.SUPPRESS)
    parser.add_argument('--mock-port', type=int, help=argparse.SUPPRESS)
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--create-delay', type=float, default=5.3)
    parser.add_argument('--admin-delay', type=float, default=.3)
    parser.add_argument('--output', default='docs/benchmarks/current-code.json')
    args = parser.parse_args()
    if args.mode == 'mock':
        run_mock(args.port)
    elif args.mode == 'service':
        run_service(args.port, args.mock_port)
    else:
        if args.trials < 1 or not all(math.isfinite(x) and 0 <= x <= 60 for x in [args.create_delay,args.admin_delay]):
            parser.error('Trials must be positive; delays must be finite and between 0 and 60 seconds.')
        asyncio.run(benchmark(args))
