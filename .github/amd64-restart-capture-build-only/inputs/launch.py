#!/usr/bin/env python3
"""One-shot native AMD64 deployment rehearsal; default is strictly offline."""
import argparse
import datetime
import hashlib
import json
import os
import platform
import re
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import collect

ROOT = Path(__file__).resolve().parent
RUN, PORT = 'lab145rcap1', 39639
SCOPE = 'lab145-native-amd64-deployment-rehearsal-only'
BASE_TIMEOUT, CLEANUP_TIMEOUT = 900, 120
PLAN_FILES = ('launch.py', 'prepare_bundle.py', 'collect.py', 'join.py', 'known-native-pins.json', 'image-pin.json',
              'statefulset-source.json', 'native-import.oci.tar', 'namespace.json', 'daemon.json', 'collectors.json')
STAGES = ('native-import', 'prove-image-reference', 'key-and-claims', 'three-ready-standalone-daemons',
          'partitioned-replacement-2-1-0', 'graceful-stop', 'collect-six-generations', 'owned-teardown')


class Hold(RuntimeError):
    pass


def must(ok, reason):
    if not ok:
        raise Hold(reason)


def digest_bytes(data):
    return hashlib.sha256(data).hexdigest()


def hash_file(p):
    fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as f:
        s = os.fstat(f.fileno())
        must(stat.S_ISREG(s.st_mode) and s.st_size <= 64*1024**2, 'nonregular-or-oversized-input')
        h = hashlib.sha256()
        total = 0
        for b in iter(lambda: f.read(1024**2), b''):
            total += len(b)
            must(total <= s.st_size, 'input-grew-during-verification')
            h.update(b)
        must(total == s.st_size and os.fstat(f.fileno()).st_mtime_ns == s.st_mtime_ns, 'input-changed-during-verification')
        return h.hexdigest()


def encode(obj):
    return (json.dumps(obj, sort_keys=True, indent=2) + '\n').encode('ascii')


def load(path, size=262144):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as f:
        s = os.fstat(fd)
        must(stat.S_ISREG(s.st_mode) and s.st_size <= size, 'nonregular-or-oversized-control-file')
        raw = f.read(size+1)
    must(len(raw) == s.st_size, 'changed-control-file')
    return collect.join.json_load(raw), digest_bytes(raw)


def write(path, obj):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as f:
        f.write(encode(obj))
        f.flush()
        os.fsync(f.fileno())


def make_plan():
    pin, _ = load(ROOT / 'image-pin.json')
    must(pin['diagnosticOnly'] is True and pin['releaseAcceptance'] is False and pin['platform'] == 'linux/amd64', 'diagnostic-image-only')
    return {'schemaVersion':1, 'scope':SCOPE, 'releaseAcceptance':False, 'allowGitHubDispatch':False,
            'timedWorkload':False, 'graphActors':0, 'mode':'standalone', 'replacements':3, 'attempt':1,
            'hostRequirement':'exclusive-ephemeral-native-linux-amd64-docker-engine',
            'cluster':RUN, 'namespace':RUN, 'apiPort':PORT, 'maximumSeconds':BASE_TIMEOUT, 'cleanupSeconds':CLEANUP_TIMEOUT,
            'podImageDigest':pin['manifestDigest'], 'podImageConfig':pin['configDigest'],
            'stages':list(STAGES), 'inputsSha256': {p: hash_file(ROOT / p) for p in PLAN_FILES}}


def verified_plan():
    expected, actual_hash = load(ROOT / 'plan.json')
    must(make_plan() == expected, 'plan-input-drift')
    return expected, actual_hash


def verify_approval(approval, plan_sha, host_sha, now):
    fields = {'approved','scope','attempt','planSha256','nativePreflightSha256','expiresAt'}
    must(isinstance(approval, dict) and approval.keys() == fields, 'approval-shape-mismatch')
    must(approval['approved'] is True and approval['scope'] == SCOPE and type(approval['attempt']) is int and approval['attempt'] == 1,
         'wrong-or-denied-approval-scope')
    must(approval['planSha256'] == plan_sha and approval['nativePreflightSha256'] == host_sha, 'approval-pin-mismatch')
    expires = approval['expiresAt']
    must(isinstance(expires, str) and re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ', expires), 'invalid-approval-expiry')
    expiry = datetime.datetime.strptime(expires, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=datetime.timezone.utc)
    must(now < expiry <= now + datetime.timedelta(hours=4), 'approval-expired-or-not-time-bounded')


def gate_native():
    must(platform.system() == 'Linux' and platform.machine() == 'x86_64', 'native-linux-amd64-required')
    must(stat.S_ISSOCK(os.stat('/var/run/docker.sock').st_mode), 'local-unix-docker-socket-required')


class Host:
    def __init__(self, tools, scratch, plan):
        self.plan, self.scratch = plan, scratch
        self.tools = {name: Path(path).resolve(strict=True) for name, path in tools.items()}
        self.pins, _ = load(ROOT / 'known-native-pins.json')
        self.tool_hashes = {name: hash_file(p) for name, p in self.tools.items()}
        must(all(self.tool_hashes[name] == dg for name, dg in self.pins['tools'].items()), 'native-tool-pin-mismatch')
        for folder in ('home','docker','tmp'):
            (scratch / folder).mkdir(mode=0o700)
        self.kube = scratch / 'kubeconfig'
        fd = os.open(self.kube, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        self.env = {'PATH':'/usr/bin:/bin', 'LANG':'C', 'LC_ALL':'C', 'HOME':str(scratch/'home'),
                    'TMPDIR':str(scratch/'tmp'), 'DOCKER_CONFIG':str(scratch/'docker'),
                    'DOCKER_HOST':'unix:///var/run/docker.sock', 'KUBECONFIG':str(self.kube)}
        self.until = time.monotonic() + BASE_TIMEOUT
        self.api = f'https://127.0.0.1:{PORT}'
        self.context = 'k3d-' + RUN
        self.ref = 'diag.invalid/mycel/commit-capture@' + plan['podImageDigest']

    def call(self, name, *args, stdin=None, max_output=524288, wait=60):
        remaining = self.until - time.monotonic()
        must(remaining > 0, 'rehearsal-bound-expired')
        argv = [str(self.tools[name]), *args]
        with tempfile.TemporaryFile(dir=self.scratch/'tmp') as output:
            completed = subprocess.run(argv, env=self.env, stdin=stdin or subprocess.DEVNULL, stdout=output,
                                       stderr=subprocess.DEVNULL, timeout=min(wait, remaining), check=False)
            must(completed.returncode == 0, f'{name}-command-failed')
            must(output.tell() <= max_output, f'{name}-output-bound')
            output.seek(0)
            return output.read(max_output+1)

    def docker(self, *args, **opts):
        return self.call('docker', *args, **opts)

    def k3d(self, *args, **opts):
        return self.call('k3d', *args, **opts)

    def kubectl(self, *args, namespace=True, **opts):
        flags = ['--kubeconfig', str(self.kube), '--context', self.context, '--server', self.api]
        if namespace:
            flags += ['-n', RUN]
        return self.call('kubectl', *flags, *args, **opts)

    def inventory(self):
        inventories = {
            'containers':self.docker('ps','-aq'),
            'volumes':self.docker('volume','ls','-q'),
            'networks':self.docker('network','ls','--no-trunc','--format','{{.Name}} {{.ID}} {{.Driver}}'),
            'images':self.docker('image','ls','--no-trunc','--format','{{.Repository}}:{{.Tag}} {{.ID}}'),
        }
        return {k: sorted(set(v.decode('utf-8').splitlines())) for k,v in inventories.items()}

    def native_preflight(self, plan_hash, nonce, root):
        details = json.loads(self.docker('info','--format','{{json .}}'))
        must(details['OSType'] == 'linux' and details['Architecture'] in ('x86_64','amd64'), 'non-native-engine')
        must(details['ServerVersion'] == self.pins['dockerVersion'] and details['NCPU'] >= 4 and details['MemTotal'] >= 6*1024**3,
             'engine-version-or-capacity-mismatch')
        inv = self.inventory()
        must(not inv['containers'] and not inv['volumes'], 'engine-not-exclusively-empty')
        must({x.split()[0] for x in inv['networks']} == {'bridge','host','none'} and len(inv['networks']) == 3, 'nondefault-docker-network')
        for helper in self.pins['helpers']:
            row, = json.loads(self.docker('image','inspect',helper['alias']))
            must(row['Id'] == helper['config'] and row['Os'] == 'linux' and row['Architecture'] == 'amd64', 'uncached-or-drifted-k3d-helper')
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as port:
            port.bind(('127.0.0.1', PORT))
        return {'schemaVersion':1, 'scope':SCOPE, 'platform':'linux/amd64','planSha256':plan_hash, 'port':PORT,
                'leaseNonce':nonce,'runRootSha256':digest_bytes(os.fsencode(root.resolve())),
                'engineSha256':digest_bytes(details['ID'].encode()), 'dockerVersion':details['ServerVersion'],
                'inventorySha256':digest_bytes(encode(inv)), 'toolSha256':self.tool_hashes, 'exclusiveEmpty':True,
                'releaseAcceptance':False}

    def verify_engine_id(self, expected_hash):
        raw = self.docker('info','--format','{{.ID}}').strip()
        must(digest_bytes(raw) == expected_hash, 'engine-identity-changed')

    def verify_owned_node(self):
        node = 'k3d-' + RUN + '-server-0'
        info, = json.loads(self.docker('inspect',node))
        labels = info['Config']['Labels']
        must(labels['k3d.cluster'] == RUN and labels['diagnostic.myceldb.io/lease'] == self.lease, 'unowned-k3d-node')
        return node, info

    def import_and_start(self, metrics):
        self.k3d('cluster','create',RUN,'--servers','1','--agents','0','--image', self.pins['helpers'][0]['alias'],
                 '--api-port',f'127.0.0.1:{PORT}','--no-lb','--no-image-volume','--wait','--timeout','150s',
                 '--kubeconfig-update-default=false','--kubeconfig-switch-context=false',
                 '--runtime-label',f'diagnostic.myceldb.io/lease={self.lease}@server:0',
                 '--k3s-arg=--disable=traefik,servicelb,metrics-server@server:0', wait=170)
        node, info = self.verify_owned_node()
        must(info['Image'] == self.pins['helpers'][0]['config'], 'running-k3s-image-mismatch')
        raw = self.k3d('kubeconfig','get',RUN)
        must(0 < len(raw) <= 65536, 'kubeconfig-bound')
        self.kube.write_bytes(raw)
        q = json.loads(self.call('kubectl','--kubeconfig',str(self.kube),'config','view','--minify','-o','json'))
        ctx, = q['contexts']
        cluster, = q['clusters']
        user, = q['users']
        must(q['current-context'] == self.context and ctx['name'] == self.context and cluster['cluster']['server'] == self.api,
             'unexpected-kubeconfig-context-or-endpoint')
        must(set(user['user']) == {'client-certificate-data','client-key-data'} and
             set(cluster['cluster']) == {'certificate-authority-data','server'}, 'unexpected-kubeconfig-auth-provider')
        prefix = ('exec', node, 'k3s', 'ctr', '--namespace', 'k8s.io')
        with (ROOT / 'native-import.oci.tar').open('rb') as artifact:
            self.docker('exec','-i',*prefix[1:],'images','import','--platform','linux/amd64','-', stdin=artifact, wait=150)
        metrics['lastStage'] = 'prove-image-reference'
        images = self.docker(*prefix,'images','ls').decode().splitlines()
        entries = [r.split() for r in images if r.split() and r.split()[0] == self.ref]
        must(len(entries) == 1 and entries[0][2] == self.plan['podImageDigest'], 'pinned-image-reference-not-imported')
        metrics['manifestDigestVerified'] = True

    def pod_map(self, owner_uid):
        payload = json.loads(self.kubectl('get','pods','-l',f'diagnostic.myceldb.io/run={RUN},app=myceld','-o','json'))
        observed = {}
        for pod in payload['items']:
            meta, status = pod['metadata'], pod.get('status',{})
            must(meta['namespace'] == RUN and re.fullmatch(r'myceld-[012]', meta['name']) and collect.UID.fullmatch(meta['uid']), 'unexpected-daemon-pod')
            owners = [x for x in meta['ownerReferences'] if x.get('controller') is True]
            must(len(owners) == 1 and owners[0]['uid'] == owner_uid and owners[0]['kind'] == 'StatefulSet' and owners[0]['name'] == 'myceld', 'unexpected-pod-owner')
            statuses = [s for s in status.get('containerStatuses',[]) if s['name'] == 'myceld']
            must(len(statuses) <= 1, 'ambiguous-daemon-generation')
            if statuses:
                s = statuses[0]
                must(s['restartCount'] == 0, 'unexpected-container-restart')
                if s['ready']:
                    must(self.verify_image_id(s['imageID']), 'runtime-image-id-mismatch')
            ready = bool(statuses and statuses[0]['ready'] and not meta.get('deletionTimestamp'))
            observed[int(meta['name'][-1])] = (meta['uid'], ready)
        return observed

    def verify_image_id(self, rid):
        return rid in (self.plan['podImageConfig'], self.plan['podImageDigest'], self.ref) or rid == 'docker-pullable://' + self.ref

    def wait_pods(self, owner, previous=None, ordinal=None):
        until = min(self.until, time.monotonic()+110)
        target_uid = None
        while time.monotonic() < until:
            pods = self.pod_map(owner)
            if previous is not None:
                for slot in set(previous)-{ordinal}:
                    must(slot in pods and pods[slot] == (previous[slot],True), 'unexpected-concurrent-pod-change')
                if ordinal in pods and pods[ordinal][0] != previous[ordinal]:
                    new = pods[ordinal][0]
                    must(target_uid in (None,new), 'multiple-replacements-for-one-slot')
                    target_uid = new
            if set(pods) == {0,1,2} and all(ready for _,ready in pods.values()) and (previous is None or target_uid is not None):
                return {i:uid for i,(uid,_) in pods.items()}
            time.sleep(0.5)
        raise Hold('owned-pod-readiness-or-replacement-deadline')

    def read_claims(self, out, roster):
        claims = self.scratch / 'claims'
        claims.mkdir(mode=0o700)
        for slot in range(3):
            name = f'capture-{slot}'
            self.kubectl('wait','--for=condition=Ready',f'pod/{name}','--timeout=65s',wait=72)
            helper = json.loads(self.kubectl('get','pod',name,'-o','json'))
            st, = helper['status']['containerStatuses']
            must(st['name'] == 'capture' and st['ready'] and st['restartCount'] == 0 and self.verify_image_id(st['imageID']), 'unverified-collector-image')
            volume, = helper['spec']['volumes']
            mount, = helper['spec']['containers'][0]['volumeMounts']
            claim = f'commit-trace-myceld-{slot}'
            must(volume['persistentVolumeClaim'] == {'claimName':claim,'readOnly':True} and mount['readOnly'] is True and mount['mountPath'] == '/read-trace',
                 'unexpected-collector-volume')
            prefix = ('exec',name,'-c','capture','--')
            actual = self.kubectl(*prefix,'/bin/stat','-c','%a','/read-trace/frames').strip()
            must(actual == b'700', 'nonprivate-live-trace-directory')
            names = self.kubectl(*prefix,'/bin/ls','-A1','/read-trace/frames',max_output=1024).decode().splitlines()
            must(len(names) <= collect.MAX_FILES and all(collect.FILENAME.fullmatch(n) for n in names), 'unexpected-live-capture-file')
            dest = claims / f'slot-{slot}'
            dest.mkdir(mode=0o700)
            for n in sorted(names):
                p = '/read-trace/frames/' + n
                spec = self.kubectl(*prefix,'/bin/stat','-c','%f %h %s',p,max_output=256).split()
                mode, links, size = int(spec[0],16), int(spec[1]), int(spec[2])
                must(stat.S_ISREG(mode) and stat.S_IMODE(mode) == 0o600 and links == 1 and 0 <= size <= collect.TRACE_LIMIT, 'invalid-live-trace-file-metadata')
                data = self.kubectl(*prefix,'/bin/cat',p,max_output=collect.TRACE_LIMIT)
                must(len(data) == size and self.kubectl(*prefix,'/bin/stat','-c','%f %h %s',p,max_output=256).split() == spec, 'live-trace-file-changed')
                fd = os.open(dest/n, os.O_CREAT|os.O_EXCL|os.O_WRONLY, 0o600)
                with os.fdopen(fd,'wb') as f:
                    f.write(data)
        return collect.export(claims, roster, out)

    def rehearse(self, output, metrics):
        metrics['lastStage'] = 'native-import'
        self.import_and_start(metrics)
        metrics['lastStage'] = 'key-and-claims'
        self.kubectl('create','-f',str(ROOT/'namespace.json'), namespace=False)
        key = os.urandom(32)
        key_file = self.scratch / 'key'
        fd = os.open(key_file, os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        with os.fdopen(fd, 'wb') as f:
            f.write(key)
        try:
            self.kubectl('create','secret','generic','commit-trace-key',f'--from-file=key={key_file}')
        finally:
            key_file.unlink()
        self.kubectl('create','-f',str(ROOT/'daemon.json'))
        owner = json.loads(self.kubectl('get','statefulset/myceld','-o','json'))['metadata']['uid']
        must(collect.UID.fullmatch(owner), 'invalid-statefulset-identity')
        metrics['lastStage'] = 'three-ready-standalone-daemons'
        current = self.wait_pods(owner)
        roster = {f'slot-{i}':[collect.pod_tag(key,uid)] for i,uid in current.items()}
        # Keep each ordinal observable. This is one controlled partitioned rollout,
        # not an attempt to reproduce the original uninstrumented fault.
        metrics['lastStage'] = 'partitioned-replacement-2-1-0'
        self.kubectl('rollout','restart','statefulset/myceld')
        for i in (2,1,0):
            patch = json.dumps({'spec':{'updateStrategy':{'rollingUpdate':{'partition':i}}}})
            self.kubectl('patch','statefulset/myceld','--type=merge','-p',patch)
            current = self.wait_pods(owner, current, i)
            roster[f'slot-{i}'].append(collect.pod_tag(key,current[i]))
        metrics['lastStage'] = 'graceful-stop'
        self.kubectl('scale','statefulset/myceld','--replicas=0')
        until = min(self.until, time.monotonic()+80)
        while self.pod_map(owner):
            must(time.monotonic() < until, 'daemon-writer-still-present')
            time.sleep(0.5)
        for i in range(3):
            claim = f'commit-trace-myceld-{i}'
            value = json.loads(self.kubectl('get','pvc',claim,'-o','json'))
            must(value['status']['phase'] == 'Bound' and value['metadata']['name'] == claim and value['metadata']['namespace'] == RUN, 'unbound-or-unowned-trace-claim')
        metrics['lastStage'] = 'collect-six-generations'
        self.kubectl('create','-f',str(ROOT/'collectors.json'))
        capture = self.read_claims(output, roster)
        metrics['captureComplete'] = capture['coverageComplete']
        must(capture['coverageComplete'], 'incomplete-generation-capture')


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    group = p.add_mutually_exclusive_group()
    group.add_argument('--write-draft-plan', action='store_true', help=argparse.SUPPRESS)
    group.add_argument('--native-preflight', action='store_true', help='read-only preflight on an already provisioned, dedicated native host')
    group.add_argument('--run-approved', action='store_true', help='requires a separately approved matching plan and native host receipt')
    p.add_argument('--docker', default='/usr/bin/docker')
    p.add_argument('--k3d', default='/usr/local/bin/k3d')
    p.add_argument('--kubectl', default='/usr/local/bin/kubectl')
    p.add_argument('--run-root', type=Path)
    p.add_argument('--approval', type=Path)
    args = p.parse_args(argv)
    try:
        if args.write_draft_plan:
            write(ROOT / 'plan.json', make_plan())
            return 0
        plan, plan_sha = verified_plan()
        if not args.native_preflight and not args.run_approved:
            must(not args.approval and not args.run_root, 'unexpected-offline-arguments')
            print(encode({'dryPlan':True,'planSha256':plan_sha,'scope':SCOPE,'stages':plan['stages'],'releaseAcceptance':False}).decode(), end='')
            return 0
        must(args.run_root is not None and args.run_root.is_absolute(), 'private-absolute-run-root-required')
        gate_native()
        os.umask(0o077)
        root = args.run_root
        if args.native_preflight:
            must(args.approval is None, 'preflight-does-not-consume-approval')
            root.mkdir(mode=0o700)
            lease = os.urandom(16).hex()
        else:
            st = root.lstat()
            must(stat.S_ISDIR(st.st_mode) and stat.S_IMODE(st.st_mode) == 0o700 and st.st_uid == os.getuid(), 'unowned-run-root')
            must(args.approval is not None, 'explicit-approval-file-required')
            before, host_sha = load(root/'native-preflight.json')
            approval, approval_sha = load(args.approval, 4096)
            verify_approval(approval, plan_sha, host_sha, datetime.datetime.now(datetime.timezone.utc))
            lease = before['leaseNonce']
            must(collect.join.is_tag(lease) and before['runRootSha256'] == digest_bytes(os.fsencode(root.resolve())), 'unexpected-preflight-lease')
            must(not (root/'consumed.json').exists(), 'approval-already-consumed')
        tools = {'k3d':args.k3d,'kubectl':args.kubectl,'docker':args.docker}
        with tempfile.TemporaryDirectory(prefix='lab145-native-') as scratch:
            host = Host(tools, Path(scratch), plan)
            host.lease = lease
            preflight = host.native_preflight(plan_sha, lease, root)
            if args.native_preflight:
                write(root/'native-preflight.json', preflight)
                return 0
            must(before == preflight, 'native-preflight-drift')
            # The exclusive durable receipt must exist before the first mutation.
            write(root/'consumed.json', {'scope':SCOPE,'attempt':1,'approvalSha256':approval_sha,
                                        'nativePreflightSha256':host_sha,'planSha256':plan_sha})
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            result = {'scope':SCOPE,'planSha256':plan_sha,'attempt':1,'releaseAcceptance':False,'timedWorkload':False,
                      'captureComplete':False,'manifestDigestVerified':False,'outcome':'inconclusive','cleanupVerified':False}
            def interrupt(_sig, _frame):
                raise Hold('operator-interrupted')
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, interrupt)
            try:
                host.rehearse(root/'capture', result)
                result['outcome'] = 'rehearsal-passed'
            except Hold as err:
                result['failure'] = str(err)
            except Exception:
                result['failure'] = 'bounded-runtime-failure'
            finally:
                # Handle cancellation once, but do not interrupt cleanup of this
                # uniquely named cluster on a second terminal signal.
                for sig in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(sig, signal.SIG_IGN)
                host.until = time.monotonic()+CLEANUP_TIMEOUT
                try:
                    host.verify_engine_id(preflight['engineSha256'])
                    if digest_bytes(encode(host.inventory())) != preflight['inventorySha256']:
                        host.verify_owned_node()
                        host.k3d('cluster','delete',RUN,wait=90)
                    result['cleanupVerified'] = digest_bytes(encode(host.inventory())) == preflight['inventorySha256']
                    if result['cleanupVerified']:
                        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                            probe.bind(('127.0.0.1', PORT))
                except Exception:
                    result['cleanupVerified'] = False
                if not result['cleanupVerified']:
                    result['outcome'] = 'inconclusive'
                write(root/'rehearsal.json', result)
            return 0 if result['outcome'] == 'rehearsal-passed' else 1
    except Hold as err:
        print(f'Rehearsal refused: {err}.', file=sys.stderr)
        return 2
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        print('Rehearsal refused: invalid or unavailable inputs.', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
