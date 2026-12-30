"""Run the Bulk contract tests on one expiring Neon child and attest its deletion."""

import errno
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlencode, urlsplit

ROOT = Path(__file__).resolve().parents[2]
RECEIPT = ROOT / 'target/bulk-neon-gate.json'
INTENT = ROOT / 'artifacts/bulk-neon-intent.json'
INVENTORY = Path(__file__).with_name('bulk-neon-tests.json')


class GateError(Exception):
    pass


class CreateRejected(GateError):
    pass


def require(condition, message):
    if not condition:
        raise GateError(message)


def utcnow():
    return datetime.now(timezone.utc)


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True).strip()


def check_source(expected):
    require(not git('status', '--porcelain', '--untracked-files=normal'), 'Gate requires a clean checkout')
    head = git('rev-parse', 'HEAD')
    require(not expected or head == expected, 'Candidate commit changed')
    return head, git('rev-parse', 'HEAD^{tree}')


def resolve_executable(name):
    return shutil.which(name) or name


def resolve_neon_command():
    executable = resolve_executable('neon')
    if os.name == 'nt' and executable.lower().endswith(('.cmd', '.bat')):
        base_dir = os.path.dirname(os.path.realpath(executable))
        cli_js = os.path.join(base_dir, 'node_modules', 'neon', 'dist', 'cli.js')
        if os.path.isfile(cli_js):
            node_exe = os.path.join(base_dir, 'node.exe')
            node = node_exe if os.path.isfile(node_exe) else resolve_executable('node')
            return [node, cli_js]
    return [executable]


def api(path, method='GET', body=None):
    args = [*resolve_neon_command(), 'api', path, '--no-analytics', '-X', method]
    if body is not None:
        # Requests have only non-secret resource names, types and expiration.
        args.extend(['--data', json.dumps(body)])
    # CLI responses can contain passwords. Never copy their headers, bodies or stderr into logs.
    create = method == 'POST' and path.endswith('/branches')
    if create:
        args.append('--include')
    result = subprocess.run(args, capture_output=True, text=True, timeout=60)
    response = result.stdout
    if create:
        header, _, response = response.partition('\n\n')
        status = re.match(r'^HTTP (\d{3})\b', header)
        if status and int(status[1]) in {400, 401, 403, 404, 422}:
            raise CreateRejected(f'Neon rejected the branch creation (HTTP {status[1]})')
    if result.returncode:
        raise GateError(f'Neon control plane failed: {method} {path.split("?")[0]}')
    try:
        return json.loads(response) if response.strip() else {}
    except ValueError:
        raise GateError('Neon returned an unexpected response') from None


def finish_operations(base, response):
    for item in response.get('operations', []):
        operation = item
        deadline = time.monotonic() + 180
        while operation['status'] != 'finished':
            require(operation['status'] in {'scheduling', 'running'} and time.monotonic() < deadline,
                    f'Neon operation did not finish: {item["id"]}')
            time.sleep(1)
            operation = api(f'{base}/operations/{item["id"]}')['operation']


def attest_child(branch, project, parent, name):
    require(branch.get('project_id') == project and branch.get('parent_id') == parent
            and branch.get('name') == name and branch.get('id') != parent and not branch.get('default')
            and not branch.get('protected'), 'Child branch ownership mismatch')


def locate_child(base, name):
    rows = api(base + '/branches?' + urlencode({'search': name, 'limit': 100}))['branches']
    matches = [row for row in rows if row['name'] == name]
    require(len(matches) <= 1, 'Ambiguous child branch identity')
    return matches[0] if matches else None


def branch_by_id(base, child_id):
    result = subprocess.run([*resolve_neon_command(), 'api', f'{base}/branches/{child_id}', '--include', '--no-analytics'],
                            capture_output=True, text=True, timeout=60)
    status = result.stdout.partition('\n')[0].split()
    require(len(status) >= 2 and status[0] == 'HTTP', 'Missing control-plane HTTP status for child')
    if status[1] == '404':
        return None
    require(status[1] == '200' and result.returncode == 0, 'Unable to confirm child by ID')
    return json.loads(result.stdout.partition('\n\n')[2])['branch']


def remove_child(base, project, parent, name, child_id):
    if child_id is None:
        for attempt in range(12):
            row = locate_child(base, name)
            if row is not None:
                child_id = row['id']
                break
            time.sleep(2)
        else:
            raise GateError('Create result uncertain: no child ID available to verify cleanup')
    row = branch_by_id(base, child_id)
    if row is not None:
        attest_child(row, project, parent, name)
        require(child_id is None or row['id'] == child_id, 'Refusing to delete a different branch')
        child_id = row['id']
        finish_operations(base, api(f'{base}/branches/{child_id}', 'DELETE'))
    for attempt in range(15):
        exists = branch_by_id(base, child_id)
        endpoints = api(f'{base}/endpoints')['endpoints']
        if exists is None and not any(e['branch_id'] == child_id for e in endpoints):
            return {'branch_absent': True, 'endpoints_absent': True}
        time.sleep(2)
    raise GateError('Branch or endpoints still present after deletion')


def confirm_cleanup(base, project, parent, name, child, create_rejected):
    if create_rejected and child is None and locate_child(base, name) is None:
        # A definitive rejection created neither a branch nor its requested endpoint.
        return {'branch_absent': True, 'endpoints_absent': True}
    return remove_child(base, project, parent, name, child)


def attest_session(conn, role, db, branch, endpoint):
    version, actual_role, actual_db, br, ep = conn.execute(
        "SELECT current_setting('server_version_num')::integer, current_user, current_database(), "
        "current_setting('neon.branch_id', true), current_setting('neon.endpoint_id', true)"
    ).fetchone()
    require(version // 10000 == 17 and actual_role == role and actual_db == db
            and (not br or br == branch) and (not ep or ep == endpoint) and conn.pgconn.ssl_in_use,
            'Database connection failed scope, PostgreSQL version or TLS verification')
    return version


def database_environment(base, branch, endpoint, host, receipt):
    import psycopg
    from psycopg import sql

    databases = api(f'{base}/branches/{branch}/databases')['databases']
    bootstrap = next((db['owner_name'] for db in databases if db['name'] == 'neondb'), None)
    require(bootstrap, 'Assigned PG17 baseline needs a neondb database owner')
    suffix = uuid.uuid4().hex[:16]
    database = 'bulk_gate_' + suffix
    runtime = 'bulk_run_' + suffix
    owner = 'bulk_ddl_' + suffix
    owner_pass = secrets.token_urlsafe(36)
    password = secrets.token_urlsafe(36)
    finish_operations(base, api(f'{base}/branches/{branch}/databases', 'POST',
                                {'database': {'name': database, 'owner_name': bootstrap}}))
    params = {'branch_id': branch, 'endpoint_id': endpoint, 'database_name': database, 'role_name': bootstrap, 'pooled': 'false'}
    uri = urlsplit(api(base + '/connection_uri?' + urlencode(params))['uri'])
    require(uri.scheme in {'postgresql', 'postgres'} and uri.hostname == host and uri.port in {5432, None}
            and unquote(uri.username or '') == bootstrap and unquote(uri.path.lstrip('/')) == database and uri.password,
            'Direct connection URI did not match the attested child endpoint, database and owner')
    bootstrap_pass = unquote(uri.password)
    # A bundled libpq can have a different default CA directory than the host OS.
    system_bundle = '/etc/ssl/cert.pem'
    root_cert = os.environ.get('PGSSLROOTCERT') or (system_bundle if Path(system_bundle).is_file() else 'system')
    config = dict(host=host, port=5432, dbname=database, sslmode='verify-full', sslrootcert=root_cert, connect_timeout=25)

    def connect(user, password, **options):
        try:
            return psycopg.connect(**config, user=user, password=password, **options)
        except psycopg.OperationalError as error:
            # libpq receives separate parameters. Only log known diagnostic categories.
            reason = str(error).lower()
            categories = ('certificate verify failed', 'root certificate', 'unable to get local issuer',
                          'hostname mismatch', 'password authentication failed', 'endpoint id is not specified',
                          'could not translate host name', 'connection refused', 'timeout', 'ssl handshake',
                          'insecure connection', 'could not load', 'connection is insecure',
                          'channel binding', 'database does not exist', 'server closed the connection')
            diagnosis = next((item for item in categories if item in reason), 'connection establishment')
            raise GateError(f'PostgreSQL connection failed for {user}: {diagnosis}') from None

    with connect(bootstrap, bootstrap_pass, autocommit=True) as conn:
        version = attest_session(conn, bootstrap, database, branch, endpoint)
        for role_name, secret in ((owner, owner_pass), (runtime, password)):
            conn.execute(sql.SQL('CREATE ROLE {} LOGIN PASSWORD {}').format(sql.Identifier(role_name), sql.Literal(secret)))
        conn.execute(sql.SQL('GRANT CREATE, CONNECT ON DATABASE {} TO {}').format(sql.Identifier(database), sql.Identifier(owner)))
        conn.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(sql.Identifier(database), sql.Identifier(runtime)))
    with connect(owner, owner_pass) as conn:
        attest_session(conn, owner, database, branch, endpoint)
        require(conn.execute("SELECT has_database_privilege(current_database(), 'CREATE') AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls) FROM pg_roles WHERE rolname = current_user").fetchone()[0], 'Invalid schema owner privileges')
    with connect(runtime, password) as conn:
        attest_session(conn, runtime, database, branch, endpoint)
        privileged = conn.execute("SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls "
                                  "OR has_database_privilege(current_database(), 'CREATE') OR pg_has_role(%s, 'MEMBER') "
                                  "FROM pg_roles WHERE rolname = current_user", (owner,)).fetchone()[0]
        require(not privileged, 'Runtime identity is privileged')
    receipt.update(pg_version_num=version, tls='verify-full', database=database, owner=owner, runtime=runtime)
    return {'BULK_NEON_JDBC_URL': f'jdbc:postgresql://{host}:5432/{database}?sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory',
            'BULK_NEON_OWNER_USER': owner, 'BULK_NEON_OWNER_PASSWORD': owner_pass,
            'BULK_NEON_RUNTIME_USER': runtime, 'BULK_NEON_RUNTIME_PASSWORD': password,
            'BULK_NEON_BRANCH_ID': branch, 'BULK_NEON_ENDPOINT_ID': endpoint}


def verify_reports(folder, inventory):
    actual = {}
    for path in sorted(folder.glob('TEST-*.xml')):
        suite = ET.parse(path).getroot()
        name = suite.get('name')
        require(name in inventory and name not in actual, 'Unexpected or duplicate test suite')
        cases = suite.findall('testcase')
        require(len(cases) == int(suite.attrib['tests']) and all(int(suite.attrib[key]) == 0 for key in ('skipped', 'errors', 'failures')),
                f'Incomplete Neon test suite: {name}')
        for case in cases:
            require(case.get('classname') == name and not any(case.find(tag) is not None for tag in ('skipped', 'error', 'failure')),
                    f'Invalid Neon test result: {name}')
        actual[name] = sorted(case.attrib['name'] for case in cases)
    require(actual == {k: sorted(v) for k, v in inventory.items()}, 'Neon methods do not match the required inventory')
    return actual


def run_suite(db_env):
    # Maven receives database credentials for this disposable child only.
    allowed_env = {'PATH', 'HOME', 'USER', 'JAVA_HOME', 'LANG', 'LC_ALL', 'TMPDIR', 'MAVEN_HOME', 'M2_HOME'}
    if os.name == 'nt':
        allowed_env |= {'SYSTEMROOT', 'WINDIR', 'COMSPEC', 'USERPROFILE', 'HOMEDRIVE', 'HOMEPATH',
                        'TEMP', 'TMP', 'APPDATA', 'LOCALAPPDATA', 'PATHEXT'}
    env = {key: value for key, value in os.environ.items() if key.upper() in allowed_env}
    env.update(db_env)
    passwords = [db_env['BULK_NEON_OWNER_PASSWORD'], db_env['BULK_NEON_RUNTIME_PASSWORD']]
    proc = subprocess.Popen([resolve_executable('mvn'), '-B', '-P', 'neon-gate', 'clean', 'test'], cwd=ROOT,
                            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for line in proc.stdout:
            for secret in passwords:
                line = line.replace(secret, '***')
            print(line, end='', flush=True)
        require(proc.wait() == 0, 'Maven Neon tests failed')
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    pending = path.with_suffix('.tmp')
    pending.write_text(json.dumps(data, indent=2, sort_keys=True) + '\n')
    pending.replace(path)


@contextmanager
def checkout_custody():
    # Keep the inode outside Maven's target directory and never unlink it.
    # Closing the non-inheritable descriptor releases the kernel lock, also on process exit.
    path = INTENT.with_suffix('.lock')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a+b') as lock:
        try:
            if os.name == 'nt':
                import msvcrt
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno in {errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK, errno.EDEADLK}:
                raise GateError('Another Bulk gate or cleanup owns this checkout') from None
            raise
        yield


@checkout_custody()
def recover_cleanup():
    if not INTENT.exists():
        return
    record = json.loads(INTENT.read_text())
    if all(record['cleanup'].values()):
        return
    project, parent = record['project_id'], record['parent_id']
    require(project == os.environ.get('BULK_NEON_PROJECT_ID') and parent == os.environ.get('BULK_NEON_PARENT_ID')
            and re.fullmatch(r'bulk-rc3-gate-[0-9a-f]{8}-[0-9a-f]{12}', record['name']), 'Cleanup intent does not match assignment')
    record['cleanup'] = confirm_cleanup('/projects/' + project, project, parent, record['name'],
                                        record.get('branch_id'), record.get('create_rejected', False))
    record['finished_utc'] = utcnow().isoformat()
    save_json(INTENT, record)
    save_json(RECEIPT, record)


@checkout_custody()
def run():
    RECEIPT.unlink(missing_ok=True)
    if INTENT.exists():
        previous = json.loads(INTENT.read_text())
        require(all(previous['cleanup'].values()), 'Previous branch custody is unresolved; use --cleanup first')
    import psycopg  # Fail on missing prerequisites before provisioning.
    project, parent = (os.getenv(key, '') for key in ('BULK_NEON_PROJECT_ID', 'BULK_NEON_PARENT_ID'))
    require(re.fullmatch(r'[a-z0-9-]+', project) and re.fullmatch(r'br-[a-z0-9-]+', parent), 'Missing project/parent assignment')
    head, tree = check_source(os.getenv('BULK_NEON_EXPECTED_SHA'))
    inventory = json.loads(INVENTORY.read_text())
    ttl = (utcnow() + timedelta(minutes=90)).replace(microsecond=0)
    name = f'bulk-rc3-gate-{head[:8]}-{uuid.uuid4().hex[:12]}'
    base = '/projects/' + project
    require(api(base)['project']['pg_version'] == 17, 'Expected a PostgreSQL 17 project')
    baseline = api(f'{base}/branches/{parent}')['branch']
    require(baseline['project_id'] == project and baseline['id'] == parent and not baseline.get('expires_at'), 'Invalid durable parent')
    require(locate_child(base, name) is None, 'Generated branch name already in use')
    started = utcnow()
    receipt = {'commit': head, 'tree': tree, 'project_id': project, 'parent_id': parent, 'name': name, 'status': 'failed',
               'started_utc': started.isoformat(), 'cleanup': {'branch_absent': False, 'endpoints_absent': False}}
    child = None
    create_rejected = False
    suite_verified = False
    save_json(INTENT, receipt)
    try:
        created = api(base + '/branches', 'POST', {'branch': {'name': name, 'parent_id': parent, 'expires_at': ttl.isoformat()},
                                                  'endpoints': [{'type': 'read_write'}]})
        row = created['branch']
        attest_child(row, project, parent, name)
        child = row['id']
        receipt['branch_id'] = child
        save_json(INTENT, receipt)
        print(f'Assigned {project}/{child} to {head}', flush=True)
        finish_operations(base, created)
        row = api(f'{base}/branches/{child}')['branch']
        attest_child(row, project, parent, name)
        require(row.get('expires_at') and datetime.fromisoformat(row['expires_at'].replace('Z', '+00:00')) == ttl,
                'Native branch expiration not confirmed')
        receipt['expires_at'] = row['expires_at']
        endpoints = [ep for ep in api(base + '/endpoints')['endpoints'] if ep['branch_id'] == child]
        require(len(endpoints) == 1 and endpoints[0]['type'] == 'read_write', 'Expected a single dedicated read/write endpoint')
        endpoint = endpoints[0]['id']
        host = endpoints[0]['host']
        require(re.fullmatch(r'ep-[a-z0-9-]+', endpoint) and host.startswith(endpoint + '.') and host.endswith('.neon.tech'), 'Invalid child endpoint')
        receipt['endpoint_id'] = endpoint
        save_json(INTENT, receipt)
        db_env = database_environment(base, child, endpoint, host, receipt)
        run_suite(db_env)
        receipt['tests'] = verify_reports(ROOT / 'target/surefire-neon-reports', inventory)
        receipt['test_counts'] = {'tests': sum(map(len, receipt['tests'].values())), 'skipped': 0, 'errors': 0, 'failures': 0}
        check_source(head)
        suite_verified = True
    except Exception as problem:
        create_rejected = isinstance(problem, CreateRejected)
        if create_rejected:
            receipt['create_rejected'] = True
            save_json(INTENT, receipt)
        print(str(problem) if isinstance(problem, GateError) else f'Gate stage failed ({type(problem).__name__}, SQLSTATE={getattr(problem, "sqlstate", None)})', file=sys.stderr, flush=True)
        raise
    finally:
        try:
            receipt['cleanup'] = confirm_cleanup(base, project, parent, name, child, create_rejected)
        finally:
            finished = utcnow()
            within_ttl = started <= finished <= ttl and started < ttl <= started + timedelta(minutes=90)
            if suite_verified and receipt['cleanup']['branch_absent'] and receipt['cleanup']['endpoints_absent'] and within_ttl:
                receipt['status'] = 'passed'
            receipt['finished_utc'] = finished.isoformat()
            save_json(INTENT, receipt)
            save_json(RECEIPT, receipt)
            print(f'Bulk Neon gate {receipt["status"]}; receipt {RECEIPT.relative_to(ROOT)}', flush=True)
    require(within_ttl, 'Campaign did not finish within the assigned child TTL')
    require(receipt['status'] == 'passed', 'Incomplete test or cleanup evidence')


if __name__ == '__main__':
    def stop(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    try:
        if sys.argv[1:] == ['--cleanup']:
            recover_cleanup()
        else:
            require(not sys.argv[1:], 'Unexpected argument')
            run()
    except (Exception, KeyboardInterrupt) as error:
        # Database and CLI exceptions may carry secrets. Public failures use controlled messages only.
        print(str(error) if isinstance(error, GateError) else f'Bulk Neon gate failed ({type(error).__name__})', file=sys.stderr)
        sys.exit(1)
