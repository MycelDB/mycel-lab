#!/usr/bin/env python3
"""Protected GitHub adapter: reconstruct, attest one VM, then wait for its approval.

No input artifact or GitHub writes; never forwards the Actions token to commands.
The local launcher still independently compares the host receipt and consumes
an exclusive approval before its first Kubernetes/Docker rehearsal mutation.
"""
import datetime as dt
import hashlib
import io
import json
import os
import platform
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BUILDER = ROOT.parent/'amd64-restart-capture-build-only'/'private_handoff.py'
REPO = 'MycelDB/mycel-lab'
WORKFLOW = '.github/workflows/amd64-restart-capture-rehearsal.yml'
SCOPE = 'lab145-native-amd64-deployment-rehearsal-only'
ENVIRONMENT = 'amd64-restart-capture-rehearsal'
BUNDLE_NAME = 'rehearsal-bundle.zip'
HOSTED_MARKER = 'MYCEL_RESTART_CAPTURE_APPROVAL_V1\n'
MAX_ZIP = 64 * 1024 * 1024
WAIT_SECONDS = 540
# 16 min setup + 9 min wait + 1040 s launcher < the existing 45 min job.
SETUP_SECONDS = 16*60
RECONSTRUCT_SECONDS = 12*60
HEX = re.compile(r'[a-f0-9]{64}')
BUILD_HTTP_FAILURE = re.compile(r'public-download-failed (go-toolchain|java-runtime|antlr|zlib|registry-token|base-index|'
                                r'base-amd64-manifest|base-amd64-config|base-amd64-layer) (origin|redirect) http ([1-5][0-9]{2}|unknown)')
K3D_URL = 'https://github.com/k3d-io/k3d/releases/download/v5.9.0/k3d-linux-amd64'
KUBECTL_PATHS = ('/usr/local/bin/kubectl', '/usr/bin/kubectl')
SAFE_STAGES = {'native-import','prove-image-reference','key-and-claims','three-ready-standalone-daemons',
               'partitioned-replacement-2-1-0','graceful-stop','collect-six-generations'}
SAFE_HOST_FAILURES = {'missing-approved-protected-environment-review','bundle-reconstruction-refused',
                      'bundle-reconstruction-timed-out','bundle-reconstruction-receipt-mismatch','inner-bundle-digest-mismatch',
                      'setup-budget-expired','setup-intent-expired',
                      'insufficient-private-disk-capacity','preinstalled-binary-pin-mismatch',
                      'native-tool-download-pin-mismatch','native-engine-pin-or-capacity-mismatch',
                      'helper-staging-needs-exclusive-empty-host','helper-image-pin-mismatch','native-preflight-refused',
                      'same-vm-approval-window-expired',
                      'same-vm-approval-changed-or-expired','ambiguous-one-shot-approvals',
                      'launcher-did-not-consume-approval','collector-receipt-does-not-match-launcher'}
SAFE_REHEARSAL_FAILURES = {'incomplete-generation-capture','owned-pod-readiness-or-replacement-deadline',
                           'pinned-image-reference-not-imported','runtime-image-id-mismatch',
                           'invalid-live-trace-file-metadata','bounded-runtime-failure',
                           'unexpected-concurrent-pod-change','multiple-replacements-for-one-slot',
                           'docker-command-failed','k3d-command-failed','kubectl-command-failed'}
HELPER_ALIASES = {'rancher/k3s:v1.35.5-k3s1':'docker.io/rancher/k3s',
                  'ghcr.io/k3d-io/k3d-tools:5.9.0':'ghcr.io/k3d-io/k3d-tools',
                  'ghcr.io/k3d-io/k3d-proxy:5.9.0':'ghcr.io/k3d-io/k3d-proxy'}


class Hold(RuntimeError):
    pass


class ReconstructionDownloadFailure(Hold):
    def __init__(self, message):
        super().__init__('bundle-reconstruction-refused')
        self.diagnostic = message


def require(ok, reason):
    if not ok:
        raise Hold(reason)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def decode(value):
    def unique(pairs):
        doc = dict(pairs)
        require(len(doc) == len(pairs), 'duplicate-json-key')
        return doc
    return json.loads(value, object_pairs_hook=unique)


def sha_ok(value):
    return isinstance(value, str) and HEX.fullmatch(value) is not None


def positive_id(value):
    return type(value) is int and 0 < value < 2**63


def time_utc(value):
    require(isinstance(value, str) and re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ', value), 'invalid-timestamp')
    return dt.datetime.strptime(value, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=dt.timezone.utc)


def issue_time():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0)


def wire_time(value):
    return value.strftime('%Y-%m-%dT%H:%M:%SZ')


def write(path, data, mode=0o600):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    with os.fdopen(fd, 'wb') as f:
        f.write(data)


def json_bytes(doc):
    return (json.dumps(doc, sort_keys=True, indent=2) + '\n').encode('ascii')


def validate_intent(raw, env, pins):
    require(len(raw) <= 4096 and digest(raw) == env.get('ENABLED_INTENT_SHA256'), 'intent-pin-mismatch')
    intent = decode(raw)
    fields = {'schemaVersion','scope','repository','mode','workflowRevision','planSha256',
              'bundleSha256','buildClosureSha256','runnerImageVersion',
              'dockerBinarySha256','reviewerAccountId','approvalIssue','environmentId','environmentReviewerAccountId','setupExpiresAt'}
    require(set(intent) == fields, 'unexpected-intent-fields')
    require(type(intent['schemaVersion']) is int and intent['schemaVersion'] == 2, 'bad-intent-version')
    require(intent['scope'] == SCOPE and intent['repository'] == env.get('GITHUB_REPOSITORY') == REPO, 'wrong-repository-or-scope')
    require(env.get('GITHUB_SERVER_URL') == 'https://github.com' and env.get('GITHUB_API_URL') == 'https://api.github.com', 'wrong-github-authority')
    require(env.get('GITHUB_REF') == 'refs/heads/main' and env.get('GITHUB_RUN_ATTEMPT') == '1' and env.get('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'wrong-protected-run-identity')
    require(env.get('GITHUB_WORKFLOW_REF') == f'{REPO}/{WORKFLOW}@refs/heads/main', 'wrong-workflow-reference')
    run = env.get('GITHUB_RUN_ID', '')
    require(run.isascii() and run.isdecimal() and len(run) <= 19 and int(run) > 0 and run == env.get('ENABLED_RUN_ID'), 'workflow-run-not-armed')
    rev = intent['workflowRevision']
    require(isinstance(rev,str) and re.fullmatch(r'[a-f0-9]{40}', rev) and rev == env.get('GITHUB_SHA') == env.get('GITHUB_WORKFLOW_SHA'), 'workflow-revision-drift')
    require(env.get('RUNNER_ENVIRONMENT') == 'github-hosted' and env.get('RUNNER_OS') == 'Linux' and env.get('RUNNER_ARCH') == 'X64', 'not-native-github-hosted-amd64')
    runner = intent['runnerImageVersion']
    require(isinstance(runner,str) and re.fullmatch(r'\d{8}\.\d+\.\d+', runner) and runner == env.get('ImageVersion') and env.get('ImageOS') == 'ubuntu24', 'runner-image-drift')
    require(intent['scope'] == pins['scope'] and intent['planSha256'] == pins['planSha256']
            and intent['bundleSha256'] == pins['bundleSha256'], 'bundle-or-plan-drift')
    require(sha_ok(intent['buildClosureSha256']) and intent['buildClosureSha256'] == pins['buildClosureSha256'],
            'reconstruction-closure-pin-drift')
    require(sha_ok(intent['dockerBinarySha256']), 'missing-native-docker-pin')
    now = issue_time()
    require(now < time_utc(intent['setupExpiresAt']) <= now + dt.timedelta(hours=1), 'setup-intent-not-time-bounded')
    require(positive_id(intent['environmentId']) and positive_id(intent['environmentReviewerAccountId']), 'missing-protected-environment-reviewer-pin')
    reviewer = intent['reviewerAccountId']
    require(positive_id(reviewer) and reviewer == pins['reviewerAccountId'], 'reviewer-is-not-pinned')
    mode, issue = intent['mode'], intent['approvalIssue']
    require((mode == 'preflight-only' and type(issue) is int and issue == 0) or (mode == 'rehearsal' and positive_id(issue)), 'wrong-approval-route')
    return intent


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def host_is(url, names, suffixes=()):
    p = urllib.parse.urlsplit(url)
    return (p.scheme == 'https' and p.hostname is not None and p.username is None and p.password is None
            and p.port in (443, None) and not p.fragment
            and (p.hostname in names or any(p.hostname.endswith(suffix) for suffix in suffixes)))


def fetch_step(url, headers, cap, wait):
    req = urllib.request.Request(url, headers={'User-Agent':'mycel-lab-rehearsal/1', **headers}, method='GET')
    try:
        with HTTP.open(req, timeout=wait) as response:
            require(response.status == 200 and response.headers.get('Content-Encoding','identity') == 'identity', 'unexpected-http-response')
            content = response.read(cap+1)
            require(len(content) <= cap, 'download-size-bound')
            return content, None, response.headers.get('Link')
    except urllib.error.HTTPError as err:
        try:
            if err.code in (301,302,303,307,308):
                return None, err.headers['Location'], None
            raise Hold('github-or-download-request-failed') from None
        finally:
            err.close()


def public_download(url, cap):
    explicit = ('github.com','release-assets.githubusercontent.com','objects.githubusercontent.com',
                'github-production-release-asset-2e65be.s3.amazonaws.com')
    for _ in range(3):
        require(host_is(url, explicit), 'unexpected-tool-download-host')
        body, location, _ = fetch_step(url, {}, cap, 20)
        if location is None:
            require(body is not None, 'missing-tool-download')
            return body
        url = location
    raise Hold('tool-download-redirect-bound')


class GitHub:
    def __init__(self, token):
        require(isinstance(token,str) and 0 < len(token) <= 1024 and '\n' not in token, 'missing-read-only-actions-token')
        self.headers = {'Authorization':'Bearer '+token,'Accept':'application/vnd.github+json','X-GitHub-Api-Version':'2022-11-28'}

    def get(self, path, *, cap=512*1024):
        require(path.startswith('/') and not path.startswith('//'), 'unexpected-api-path')
        body, location, link = fetch_step('https://api.github.com/repos/'+REPO+path, self.headers, cap, 12)
        require(location is None and body is not None, 'github-api-json-redirect')
        require(link is None or 'rel="next"' not in link, 'github-api-pagination-bound')
        return decode(body)


def require_setup_approval(gh, run_id, intent):
    # GitHub may auto-create an unprotected environment. Matching variables
    # alone are not enough: require recorded approval for the exact reviewed
    # environment ID and named account on this attempt-1 run.
    history = gh.get(f'/actions/runs/{run_id}/approvals')
    require(isinstance(history,list) and len(history) <= 25, 'deployment-review-history-bound')
    matches = []
    for entry in history:
        envs = entry.get('environments') or []
        if any(e.get('id') == intent['environmentId'] and e.get('name') == ENVIRONMENT for e in envs):
            matches.append(entry)
    require(bool(matches) and all(e.get('state') == 'approved' for e in matches) and
            any(e.get('user',{}).get('id') == intent['environmentReviewerAccountId'] for e in matches),
            'missing-approved-protected-environment-review')


def zip_entries(data, expected, caps):
    require(len(data) <= MAX_ZIP, 'zip-size-bound')
    out = {}
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        items = z.infolist()
        require(len(items) == len(expected) and {m.filename for m in items} == set(expected), 'unexpected-bundle-zip-members')
        total = 0
        for m in items:
            mode = stat.S_IFMT(m.external_attr >> 16)
            require(mode in (0,stat.S_IFREG) and not m.is_dir() and not (m.flag_bits & 1) and m.compress_type in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED), 'unsafe-archive-entry')
            require(m.file_size <= caps.get(m.filename, 256*1024), 'archive-member-size-bound')
            total += m.file_size
            require(total <= MAX_ZIP, 'zip-uncompressed-size-bound')
            with z.open(m) as f:
                out[m.filename] = f.read(m.file_size+1)
            require(len(out[m.filename]) == m.file_size, 'truncated-archive-entry')
    return out


def unpack_bundle(inner, pins, dest):
    require(len(inner) == pins['bundleBytes'] and digest(inner) == pins['bundleSha256'], 'inner-bundle-digest-mismatch')
    contents = zip_entries(inner, pins['fileNames'], {'native-import.oci.tar':MAX_ZIP})
    require(digest(contents['plan.json']) == pins['planSha256'], 'plan-file-hash-mismatch')
    plan = decode(contents['plan.json'])
    require(plan['scope'] == SCOPE and plan['allowGitHubDispatch'] is False and plan['releaseAcceptance'] is False
            and plan['graphActors'] == 0 and plan['timedWorkload'] is False and plan['mode'] == 'standalone'
            and plan['replacements'] == 3 and plan['podImageDigest'] == pins['manifestDigest']
            and plan['podImageConfig'] == pins['configDigest'], 'unexpected-rehearsal-plan-scope')
    require(set(plan['inputsSha256']) == set(contents)-{'plan.json'} and plan['inputsSha256']['native-import.oci.tar'] == pins['nativeImportSha256'], 'plan-local-assets-mismatch')
    for name, sha in plan['inputsSha256'].items():
        require(re.fullmatch(r'[A-Za-z0-9._-]+', name) and name not in ('.','..') and digest(contents[name]) == sha, 'bound-input-digest-mismatch')
    dest.mkdir(mode=0o700)
    for name, body in contents.items():
        write(dest/name, body)


def setup_remaining(intent, deadline):
    remaining = deadline-time.monotonic()
    expiry = (time_utc(intent['setupExpiresAt'])-issue_time()).total_seconds()
    require(remaining > 0,'setup-budget-expired')
    require(expiry > 0,'setup-intent-expired')
    return min(remaining,expiry)


def run_builder(work, closure, wait):
    # A fresh session lets a timeout stop any still-running compiler or fetch.
    # The GitHub token, runner env files, Docker and kube config are not passed.
    env={'PATH':'/usr/bin:/bin','LANG':'C','LC_ALL':'C','HOME':str(work),'TMPDIR':str(work)}
    args=[sys.executable,'-s','-E','-B',BUILDER,work,closure]
    with tempfile.TemporaryFile(dir=work.parent) as out, subprocess.Popen(args,env=env,cwd=work,
            start_new_session=True,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.DEVNULL) as child:
        def stop_group():
            try:
                os.killpg(child.pid,signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            status=child.wait(timeout=wait)
        except subprocess.TimeoutExpired:
            stop_group()
            child.wait()
            raise Hold('bundle-reconstruction-timed-out') from None
        if status != 0:
            stop_group()
        require(out.tell()<=8192,'bundle-reconstruction-receipt-mismatch')
        out.seek(0)
        return status,out.read(8193)


def reconstruct_bundle(scratch, dest, pins, intent, deadline):
    with tempfile.TemporaryDirectory(prefix='reconstruct-',dir=scratch) as folder:
        work=Path(folder).resolve()
        status,raw=run_builder(work,intent['buildClosureSha256'],min(RECONSTRUCT_SECONDS,setup_remaining(intent,deadline)))
        try:
            summary=decode(raw)
        except (ValueError,Hold):
            raise Hold('bundle-reconstruction-receipt-mismatch' if status==0 else 'bundle-reconstruction-refused') from None
        if status != 0:
            if (isinstance(summary,dict) and set(summary)=={'failure'} and isinstance(summary['failure'],str)
                    and BUILD_HTTP_FAILURE.fullmatch(summary['failure'])):
                raise ReconstructionDownloadFailure(summary['failure'])
            raise Hold('bundle-reconstruction-refused')
        require(isinstance(summary,dict) and summary.get('buildOnly') is True and summary.get('zippedBundleUploaded') is False
                and summary.get('rehearsalAttempted') is False and summary.get('releaseAcceptance') is False
                and type(summary.get('generatedFilesVerified')) is int and summary['generatedFilesVerified']==75
                and summary.get('bundleSha256')==pins['bundleSha256'] and type(summary.get('bundleBytes')) is int
                and summary['bundleBytes']==pins['bundleBytes'] and summary.get('nativePlanSha256')==pins['planSha256']
                and summary.get('nativeImportSha256')==pins['nativeImportSha256']
                and summary.get('diagnosticImageManifestDigest')==pins['manifestDigest']
                and summary.get('diagnosticImageConfigDigest')==pins['configDigest'], 'bundle-reconstruction-receipt-mismatch')
        setup_remaining(intent,deadline)
        unpack_bundle(read_private(work/BUNDLE_NAME,MAX_ZIP),pins,dest)
    # All compiler/tool/cache/base/bundle-zip paths from reconstruction are gone
    # before we stage any runtime helper. Only the verified extracted bundle stays.


def run_cmd(args, env, wait, *, capture=False):
    with tempfile.TemporaryFile(dir=env['TMPDIR']) as out:
        result = subprocess.run([os.fspath(x) for x in args], env=env, stdin=subprocess.DEVNULL,
                                stdout=out if capture else subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=wait, check=False)
        if capture:
            require(out.tell() <= 512*1024, 'bounded-command-output')
            out.seek(0)
            result.stdout = out.read(512*1024+1)
        return result


def pinned_binary(candidates, expected):
    for name in candidates:
        try:
            p = Path(name).resolve(strict=True)
        except FileNotFoundError:
            continue
        if p.is_file() and p.stat().st_size <= MAX_ZIP and os.access(p,os.X_OK) and digest(p.read_bytes()) == expected:
            return p
    raise Hold('preinstalled-binary-pin-mismatch')


def components(folder, bundle, intent):
    pins = decode((bundle/'known-native-pins.json').read_bytes())
    docker = pinned_binary(('/usr/bin/docker',), intent['dockerBinarySha256'])
    # The old hosted pin is for the runner's binary, not the public v1.37.2
    # download (different bytes). Never substitute the matching version string.
    kubectl = pinned_binary(KUBECTL_PATHS, pins['tools']['kubectl'])
    folder.mkdir(mode=0o700)
    raw = public_download(K3D_URL, MAX_ZIP)
    require(digest(raw) == pins['tools']['k3d'], 'native-tool-download-pin-mismatch')
    write(folder/'k3d',raw,0o700)
    return {'docker':docker,'k3d':folder/'k3d','kubectl':kubectl}, pins


def prepare_helpers(paths, pins, env, *, remaining):
    docker = paths['docker']
    def invoke(*args, output=False, bound=50):
        cmd = run_cmd([docker,*args], env, min(bound,remaining()), capture=output)
        require(cmd.returncode == 0, 'isolated-helper-command-failed')
        return cmd.stdout
    def non_images():
        c = invoke('ps','-aq',output=True)
        v = invoke('volume','ls','-q',output=True)
        n = sorted(invoke('network','ls','--no-trunc','--format','{{.Name}} {{.ID}}',output=True).decode().splitlines())
        require(not c.strip() and not v.strip() and len(n) == 3 and {line.split()[0] for line in n} == {'bridge','host','none'}, 'helper-staging-needs-exclusive-empty-host')
        return n
    baseline = non_images()
    engine = decode(invoke('info','--format','{{json .}}',output=True))
    require(engine['OSType'] == 'linux' and engine['Architecture'] in ('x86_64','amd64') and engine['ServerVersion'] == pins['dockerVersion']
            and engine['NCPU'] >= 4 and engine['MemTotal'] >= 6*1024**3, 'native-engine-pin-or-capacity-mismatch')
    aliases = set(invoke('image','ls','--format','{{.Repository}}:{{.Tag}}',output=True).decode().splitlines())
    require({h['alias'] for h in pins['helpers']} == set(HELPER_ALIASES) and len(pins['helpers']) == 3, 'unexpected-helper-set')
    def check_image(ref, expected):
        image, = decode(invoke('image','inspect',ref,output=True))
        require(image['Id'] == expected and image['Os'] == 'linux' and image['Architecture'] == 'amd64', 'helper-image-pin-mismatch')
    # Verify any existing aliases before staging a single new helper. Never
    # overwrite other or mismatched tags on this job's engine.
    for h in pins['helpers']:
        if h['alias'] in aliases:
            check_image(h['alias'],h['config'])
    for h in pins['helpers']:
        if h['alias'] not in aliases:
            require(re.fullmatch(r'sha256:[a-f0-9]{64}',h['manifest']), 'helper-manifest-not-immutable')
            ref = HELPER_ALIASES[h['alias']]+'@'+h['manifest']
            invoke('pull','--quiet','--platform','linux/amd64',ref,bound=100)
            check_image(ref,h['config'])
            invoke('image','tag',ref,h['alias'])
        check_image(h['alias'],h['config'])
    require(baseline == non_images(), 'setup-changed-nonimage-inventory')
    require(invoke('info','--format','{{.ID}}',output=True).strip().decode() == engine['ID'], 'setup-engine-changed')


def make_offer(intent, run_id, intent_hash, receipt_hash, since):
    return {'scope':SCOPE, 'repository':REPO, 'runId':run_id, 'attempt':1,
            'workflowRevision':intent['workflowRevision'], 'planSha256':intent['planSha256'],
            'nativePreflightSha256':receipt_hash, 'intentSha256':intent_hash,
            'issuedAt':wire_time(since)}


def select_comment(records, offer, issue, reviewer, now):
    require(isinstance(records,list) and len(records) < 50, 'approval-comment-count-bound')
    picked = []
    for row in records:
        body = row.get('body')
        editor = row.get('user') or {}
        if editor.get('id') != reviewer or not isinstance(body,str) or not body.startswith(HOSTED_MARKER) or len(body) > 4096:
            continue
        try:
            decision = decode(body[len(HOSTED_MARKER):])
            if not isinstance(decision,dict) or set(decision) != set(offer)|{'approved','expiresAt'}:
                continue
            if any(decision[k] != offer[k] or type(decision[k]) is not type(offer[k]) for k in offer) or decision['approved'] is not True:
                continue
            require(row.get('issue_url') == f'https://api.github.com/repos/{REPO}/issues/{issue}', 'approval-comment-wrong-thread')
            require(positive_id(row.get('id')), 'approval-comment-invalid-id')
            if row['created_at'] != row['updated_at'] or not (time_utc(offer['issuedAt']) <= time_utc(row['created_at']) <= now):
                continue
            expiry = time_utc(decision['expiresAt'])
            if not now < expiry <= now+dt.timedelta(minutes=15):
                continue
            picked.append((row['id'], decision, row['created_at']))
        except (ValueError, TypeError, KeyError):
            continue
    require(len(picked) <= 1, 'ambiguous-one-shot-approvals')
    return picked[0] if picked else None


def wait_for_approval(gh, offer, intent):
    issue, reviewer = intent['approvalIssue'], intent['reviewerAccountId']
    issue_info = gh.get(f'/issues/{issue}')
    require(issue_info['number'] == issue and issue_info['state'] == 'open' and 'pull_request' not in issue_info, 'approval-thread-not-an-open-issue')
    endpoint = f'/issues/{issue}/comments?per_page=50&since='+urllib.parse.quote(offer['issuedAt'], safe='')
    end = time.monotonic()+WAIT_SECONDS
    while time.monotonic() < end:
        selected = select_comment(gh.get(endpoint), offer, issue, reviewer, issue_time())
        if selected is not None:
            cid, decision, stamp = selected
            confirmed = select_comment([gh.get(f'/issues/comments/{cid}')], offer, issue, reviewer, issue_time())
            require(confirmed == selected and time.monotonic() < end, 'same-vm-approval-changed-or-expired')
            return cid, decision
        time.sleep(min(5, max(0,end-time.monotonic())))
    raise Hold('same-vm-approval-window-expired')


def read_private(path, cap):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd,'rb') as f:
        s = os.fstat(f.fileno())
        require(stat.S_ISREG(s.st_mode) and s.st_uid == os.getuid() and s.st_nlink == 1 and s.st_size <= cap
                and stat.S_IMODE(s.st_mode) == 0o600, 'nonprivate-or-unbounded-evidence')
        data=f.read(cap+1)
        require(len(data) == s.st_size, 'changed-evidence')
        return data


def native_proof(raw, plan_sha, pins, intent):
    v = decode(raw)
    expected = {'schemaVersion','scope','platform','planSha256','port','leaseNonce','runRootSha256','engineSha256',
                'dockerVersion','inventorySha256','toolSha256','exclusiveEmpty','releaseAcceptance'}
    require(set(v) == expected and v['schemaVersion'] == 1 and v['scope'] == SCOPE and v['platform'] == 'linux/amd64'
            and v['port'] == 39639 and v['planSha256'] == plan_sha and v['exclusiveEmpty'] is True and v['releaseAcceptance'] is False,
            'native-preflight-scope-mismatch')
    require(all(sha_ok(v[k]) for k in ('runRootSha256','engineSha256','inventorySha256'))
            and re.fullmatch(r'[a-f0-9]{32}',v['leaseNonce']) and v['dockerVersion'] == pins['dockerVersion'], 'invalid-native-preflight-metadata')
    require(v['toolSha256'] == {'docker':intent['dockerBinarySha256'],**pins['tools']}, 'native-receipt-tool-pin-mismatch')
    return v


def summarized_coverage(raw):
    """Keep ordered slots, counts and digests; omit all frame/identity fields."""
    v = decode(raw)
    require(v['schemaVersion'] == 1 and v['releaseAcceptance'] is False and type(v['coverageComplete']) is bool
            and isinstance(v['slots'],list) and len(v['slots']) == 3, 'invalid-coverage-receipt')
    slots, files = [], set()
    for i, slot in enumerate(v['slots']):
        name = f'slot-{i}'
        require(slot['slot'] == name and type(slot['unexpectedGenerations']) is int and 0 <= slot['unexpectedGenerations'] <= 4
                and type(slot['complete']) is bool and len(slot['generations']) == 2, 'invalid-coverage-slot')
        gens = []
        for j, row in enumerate(slot['generations'], 1):
            require(type(row['generation']) is int and row['generation'] == j and type(row['files']) is int and 0 <= row['files'] <= 4
                    and type(row['complete']) is bool, 'invalid-coverage-generation')
            clean = {k:row[k] for k in ('generation','files','complete')}
            if row['files'] == 1:
                require(type(row['frameCount']) is int and 0 <= row['frameCount'] <= 32770 and type(row['partialTail']) is bool
                        and (row['lost'] is None or type(row['lost']) is int and 0 <= row['lost'] <= 2**63-1), 'invalid-coverage-counts')
                require(not row['complete'] or (row['lost'] == 0 and row['frameCount'] >= 2 and not row['partialTail']), 'contradictory-complete-capture')
                clean.update({k:row[k] for k in ('frameCount','partialTail','lost')})
                files.add(f'{name}-generation-{j}.trace')
            else:
                require(not row['complete'], 'ambiguous-complete-capture')
            gens.append(clean)
        require(slot['complete'] == (slot['unexpectedGenerations'] == 0 and all(g['complete'] for g in gens)), 'inconsistent-slot-completeness')
        slots.append({'slot':name,'unexpectedGenerations':slot['unexpectedGenerations'],'complete':slot['complete'],'generations':gens})
    hashes = v.get('fileSha256',{})
    require(v['coverageComplete'] == all(s['complete'] for s in slots) and set(hashes) == files and all(sha_ok(v) for v in hashes.values()), 'inconsistent-capture-completeness')
    return {'schemaVersion':1,'releaseAcceptance':False,'coverageComplete':v['coverageComplete'],'slots':slots,'fileSha256':hashes}


def require_native_runner():
    require(platform.system() == 'Linux' and platform.machine() == 'x86_64' and stat.S_ISSOCK(os.stat('/var/run/docker.sock').st_mode), 'not-native-local-linux-engine')


def launch_rehearsal(gh, scratch, out, env, pins):
    intent = validate_intent(env['INTENT_JSON'].encode(), env, pins)
    require_native_runner()
    out.mkdir(mode=0o700)
    stage = 'verify-protected-environment-review'
    deadline=time.monotonic()+SETUP_SECONDS
    receipt = {'schemaVersion':2, 'scope':SCOPE, 'releaseAcceptance':False, 'timedWorkload':False, 'rehearsalAttempted':False,
               'outcome':'inconclusive','planSha256':intent['planSha256'],'runId':env['GITHUB_RUN_ID'],'attempt':1,
               'bundleTransport':'same-vm-reconstruction','bundleReconstructed':False,'bundleSha256':intent['bundleSha256'],
               'buildClosureSha256':intent['buildClosureSha256'],'workflowRevision':intent['workflowRevision'],
               'runnerImageVersion':intent['runnerImageVersion']}
    try:
        require_setup_approval(gh,env['GITHUB_RUN_ID'],intent)
        receipt['environmentApprovalVerified']=True
        stage='reconstruct-exact-bundle-in-private-scratch'
        require(shutil.disk_usage(scratch).free >= 10*1024**3, 'insufficient-private-disk-capacity')
        setup_remaining(intent,deadline)
        bundle=scratch/'bundle'
        reconstruct_bundle(scratch,bundle,pins,intent,deadline)
        receipt['bundleReconstructed']=True
        stage = 'pinned-native-tools-and-helper-cache'
        setup_remaining(intent,deadline)
        require(shutil.disk_usage(scratch).free >= 10*1024**3, 'insufficient-private-disk-capacity')
        with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1',39639))
        paths, tool_pins = components(scratch/'bin', bundle, intent)
        for n in ('home','docker','tmp'):
            (scratch/n).mkdir(mode=0o700)
        kube=scratch/'kubeconfig'
        write(kube,b'')
        clean={'PATH':'/usr/bin:/bin','LANG':'C','LC_ALL':'C','HOME':str(scratch/'home'), 'TMPDIR':str(scratch/'tmp'),
               'DOCKER_CONFIG':str(scratch/'docker'),'DOCKER_HOST':'unix:///var/run/docker.sock','KUBECONFIG':str(kube)}
        setup_remaining(intent,deadline)
        prepare_helpers(paths,tool_pins,clean,remaining=lambda: setup_remaining(intent,deadline))
        stage = 'same-vm-read-only-preflight'
        setup_remaining(intent,deadline)
        run=scratch/'native-run'
        cmd=[sys.executable,'-s','-E','-B',bundle/'launch.py','--run-root',run]
        for n,p in paths.items():
            cmd.extend(['--'+n,p])
        require(run_cmd([*cmd,'--native-preflight'],clean,min(80,setup_remaining(intent,deadline))).returncode == 0,'native-preflight-refused')
        raw = read_private(run/'native-preflight.json',8192)
        v = native_proof(raw,intent['planSha256'],tool_pins,intent)
        require(json_bytes(v) == raw, 'native-preflight-retained-bytes-differ')
        write(out/'native-preflight.json',raw)
        same_vm_sha=digest(raw)
        receipt['nativePreflightSha256']=same_vm_sha
        setup_remaining(intent,deadline)
        if intent['mode']=='preflight-only':
            receipt['outcome']='preflight-only'
            return 0
        stage='awaiting-separate-same-vm-approval'
        offer = make_offer(intent,env['GITHUB_RUN_ID'],env['ENABLED_INTENT_SHA256'],same_vm_sha,issue_time())
        print('One-shot approval context for this VM (no workload has started):', flush=True)
        print(json.dumps(offer, sort_keys=True),flush=True)
        print(json.dumps({'platform':v['platform'],'exclusiveEmpty':v['exclusiveEmpty'],'dockerVersion':v['dockerVersion'],
                          'toolSha256':v['toolSha256'],'runnerImageVersion':intent['runnerImageVersion'],
                          'manifestDigest':pins['manifestDigest'],'configDigest':pins['configDigest']},sort_keys=True),flush=True)
        cid, decision = wait_for_approval(gh,offer,intent)
        receipt['approvalCommentId']=cid
        approval=scratch/'approval.json'
        payload={k:decision[k] for k in ('scope','attempt','planSha256','nativePreflightSha256','expiresAt','approved')}
        write(approval,json_bytes(payload))
        stage='one-isolated-deployment-rehearsal'
        status = run_cmd([*cmd,'--run-approved','--approval',approval],clean,1040).returncode
        receipt['rehearsalAttempted']=(run/'consumed.json').is_file()
        require(receipt['rehearsalAttempted'], 'launcher-did-not-consume-approval')
        consumed=decode(read_private(run/'consumed.json',8192))
        require(consumed['nativePreflightSha256'] == same_vm_sha and consumed['approvalSha256'] == digest(approval.read_bytes())
                and consumed['planSha256'] == intent['planSha256'], 'launcher-consumption-binding-mismatch')
        result=decode(read_private(run/'rehearsal.json',8192))
        require(result['scope']==SCOPE and result['planSha256']==intent['planSha256'] and result['attempt']==1
                and result['releaseAcceptance'] is False and result['timedWorkload'] is False,'unexpected-rehearsal-result')
        for field in ('captureComplete','manifestDigestVerified','cleanupVerified'):
            require(type(result[field]) is bool,'invalid-rehearsal-status')
            receipt[field]=result[field]
        if isinstance(result.get('lastStage'),str) and result['lastStage'] in SAFE_STAGES:
            receipt['rehearsalStage']=result['lastStage']
        if isinstance(result.get('failure'),str) and result['failure'] in SAFE_REHEARSAL_FAILURES:
            receipt['rehearsalFailure']=result['failure']
        coverage_path = run/'capture'/'coverage.json'
        coverage = None
        if coverage_path.exists():
            coverage = summarized_coverage(read_private(coverage_path,8192))
            write(out/'capture-coverage.json',json_bytes(coverage))
            require(coverage['coverageComplete'] == result['captureComplete'], 'collector-receipt-does-not-match-launcher')
        if (status==0 and result['outcome']=='rehearsal-passed' and coverage and coverage['coverageComplete']
                and all(receipt[k] for k in ('captureComplete','manifestDigestVerified','cleanupVerified'))):
            receipt['outcome']='rehearsal-passed'
            return 0
        return 1
    except (Hold,OSError,ValueError,KeyError,TypeError,AttributeError,RecursionError,zipfile.BadZipFile,subprocess.SubprocessError) as err:
        if isinstance(err,Hold) and str(err) in SAFE_HOST_FAILURES:
            receipt['hostFailure']=str(err)
        if isinstance(err,ReconstructionDownloadFailure):
            receipt['reconstructionDownloadFailure']=err.diagnostic
        print('Hosted rehearsal withheld or incomplete at stage '+stage+'; no retry.',file=sys.stderr)
        return 1
    finally:
        receipt['lastStage']=stage
        write(out/'receipt.json',json_bytes(receipt))


def main():
    os.umask(0o077)
    env=os.environ
    try:
        pins=decode((ROOT/'pins.json').read_bytes())
        out=Path(env['RUNNER_TEMP'])/'amd64-restart-capture-evidence'
        gh=GitHub(env.pop('GH_REHEARSAL_READ_TOKEN',''))
        with tempfile.TemporaryDirectory(prefix='lab145-hosted-', dir=env['RUNNER_TEMP']) as area:
            status=launch_rehearsal(gh,Path(area),out,env,pins)
        if (out/'receipt.json').is_file():
            with Path(env['GITHUB_OUTPUT']).open('a',encoding='ascii') as f:
                f.write('evidence_safe=true\n')
        return status
    except (Hold, OSError, KeyError, ValueError, TypeError, AttributeError, RecursionError):
        print('Hosted rehearsal setup refused; no retry.',file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
