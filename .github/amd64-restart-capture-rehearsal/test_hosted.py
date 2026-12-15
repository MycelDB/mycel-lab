import contextlib
import datetime as dt
import io
import json
import os
import stat
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import hosted as h

NOW = h.issue_time()


def envelope(*, mode='rehearsal'):
    pins = {'scope':h.SCOPE,'planSha256':'a'*64, 'bundleSha256':'b'*64, 'reviewerAccountId':1254178,
            'manifestDigest':'sha256:'+'1'*64,'configDigest':'sha256:'+'2'*64,'buildClosureSha256':'d'*64}
    intent = {'schemaVersion':2,'scope':h.SCOPE,'repository':h.REPO,'mode':mode,
              'workflowRevision':'c'*40, 'planSha256':pins['planSha256'], 'bundleSha256':pins['bundleSha256'],
              'buildClosureSha256':pins['buildClosureSha256'],'dockerBinarySha256':'e'*64,
              'runnerImageVersion':'20261122.23.1','approvalIssue':9 if mode=='rehearsal' else 0,
              'reviewerAccountId':1254178,'environmentId':25,'environmentReviewerAccountId':812,
              'setupExpiresAt':h.wire_time(NOW+dt.timedelta(minutes=30))}
    env = {'GITHUB_REPOSITORY':h.REPO,'GITHUB_SERVER_URL':'https://github.com','GITHUB_API_URL':'https://api.github.com',
           'GITHUB_REF':'refs/heads/main','GITHUB_RUN_ATTEMPT':'1','GITHUB_EVENT_NAME':'workflow_dispatch',
           'GITHUB_WORKFLOW_REF':f'{h.REPO}/{h.WORKFLOW}@refs/heads/main','GITHUB_RUN_ID':'3102','ENABLED_RUN_ID':'3102',
           'GITHUB_SHA':intent['workflowRevision'],'GITHUB_WORKFLOW_SHA':intent['workflowRevision'],
           'RUNNER_ENVIRONMENT':'github-hosted','RUNNER_OS':'Linux','RUNNER_ARCH':'X64','ImageOS':'ubuntu24',
           'ImageVersion':intent['runnerImageVersion'],'GH_REHEARSAL_READ_TOKEN':'synthetic-test-token'}
    arm(env,intent)
    return env,intent,pins


def arm(env, intent):
    env['INTENT_JSON']=h.json_bytes(intent).decode()
    env['ENABLED_INTENT_SHA256']=h.digest(env['INTENT_JSON'].encode())


def offer_for(intent, env):
    return h.make_offer(intent,env['GITHUB_RUN_ID'],env['ENABLED_INTENT_SHA256'],'f'*64,NOW)


def comment(offer, issue=9, **changes):
    approved={'approved':True,'expiresAt':h.wire_time(NOW+dt.timedelta(minutes=10)),**offer,**changes}
    stamp=h.wire_time(NOW)
    return {'id':49,'user':{'id':1254178},'issue_url':f'https://api.github.com/repos/{h.REPO}/issues/{issue}',
            'created_at':stamp,'updated_at':stamp,'body':h.HOSTED_MARKER+json.dumps(approved)}


def zipped(items):
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w') as z:
        for name, contents in items:
            z.writestr(name,contents)
    return buf.getvalue()


def bundle_fixture():
    files={'launch.py':b'fixture-not-executable', 'native-import.oci.tar':b'fake-oci'}
    plan={'scope':h.SCOPE,'allowGitHubDispatch':False,'releaseAcceptance':False,'graphActors':0,'timedWorkload':False,
          'mode':'standalone','replacements':3,
          'podImageDigest':'sha256:'+'1'*64, 'podImageConfig':'sha256:'+'2'*64,
          'inputsSha256':{k:h.digest(v) for k,v in files.items()}}
    files['plan.json']=h.json_bytes(plan)
    inner=zipped(files.items())
    pins={'fileNames':list(files),'bundleBytes':len(inner),'bundleSha256':h.digest(inner),
          'planSha256':h.digest(files['plan.json']),'manifestDigest':plan['podImageDigest'],
          'configDigest':plan['podImageConfig'],'nativeImportSha256':h.digest(files['native-import.oci.tar'])}
    return files,inner,pins


def build_receipt(pins):
    return {'buildOnly':True,'zippedBundleUploaded':False,'rehearsalAttempted':False,'releaseAcceptance':False,
            'generatedFilesVerified':75,'bundleSha256':pins['bundleSha256'],'bundleBytes':pins['bundleBytes'],
            'nativePlanSha256':pins['planSha256'],'nativeImportSha256':pins['nativeImportSha256'],
            'diagnosticImageManifestDigest':pins['manifestDigest'],'diagnosticImageConfigDigest':pins['configDigest']}


def coverage_fixture(complete):
    slots, hashes=[],{}
    for i in range(3):
        name=f'slot-{i}'
        this_complete=i != 2 or complete
        rows=[{'generation':1,'files':1,'complete':True,'frameCount':2,'partialTail':False,'lost':0,
               'nonSchemaIdentity':'synthetic-private'}, {'generation':2,'complete':this_complete,'files':int(this_complete)}]
        hashes[f'{name}-generation-1.trace']='a'*64
        if this_complete:
            rows[1].update(frameCount=2,partialTail=False,lost=0)
            hashes[f'{name}-generation-2.trace']='b'*64
        slots.append({'slot':name,'generations':rows,'unexpectedGenerations':0,'complete':this_complete})
    return {'schemaVersion':1,'releaseAcceptance':False,'coverageComplete':complete,'slots':slots,'fileSha256':hashes}


class HostedTests(unittest.TestCase):
    def test_intent_rejects_drift_and_unapproved_run(self):
        e,i,p=envelope()
        self.assertEqual(h.validate_intent(e['INTENT_JSON'].encode(),e,p),i)
        for k,v in [('ImageVersion','20261123.1.0'),('RUNNER_ARCH','ARM64'),('GITHUB_RUN_ATTEMPT','2'),
                    ('GITHUB_WORKFLOW_SHA','9'*40),('ENABLED_RUN_ID','3103'),('ENABLED_INTENT_SHA256','z'*64),
                    ('GITHUB_REF','refs/heads/develop'),('GITHUB_API_URL','https://example.invalid')]:
            with self.subTest(field=k), self.assertRaises(h.Hold):
                h.validate_intent(e['INTENT_JSON'].encode(),dict(e,**{k:v}),p)
        for patch_values in ({'reviewerAccountId':13},{'environmentId':True},{'artifactId':3102},
                             {'schemaVersion':1},{'buildClosureSha256':'f'*64},{'buildClosureSha256':False},
                             {'scope':'protected-release-gate'},{'mode':'preflight-only','approvalIssue':9},
                             {'setupExpiresAt':h.wire_time(NOW-dt.timedelta(seconds=1))}):
            mutated=dict(i,**patch_values)
            configured=dict(e)
            arm(configured,mutated)
            with self.subTest(pins=patch_values), self.assertRaises(h.Hold):
                h.validate_intent(configured['INTENT_JSON'].encode(),configured,p)

    def test_actual_environment_review_required_even_if_variables_armed(self):
        e,i,_=envelope()
        review={'state':'approved','environments':[{'name':h.ENVIRONMENT,'id':i['environmentId']}],
                'user':{'id':i['environmentReviewerAccountId']}}
        def call(records):
            def api(path):
                self.assertEqual(path,'/actions/runs/3102/approvals')
                return records
            return h.require_setup_approval(SimpleNamespace(get=api),e['GITHUB_RUN_ID'],i)
        call([review])
        for notes in ([],[dict(review,state='rejected')],[dict(review,user={'id':22})],
                      [dict(review,environments=[{'name':h.ENVIRONMENT,'id':42}])]):
            with self.assertRaises(h.Hold):
                call(notes)

    def test_structured_approval_is_bound_to_this_host_offer(self):
        e,i,_=envelope(); offer=offer_for(i,e)
        row=comment(offer)
        found=h.select_comment([row],offer,9,1254178,NOW)
        self.assertEqual(found[0],49)
        for bad in [comment(offer,nativePreflightSha256='9'*64),comment(offer,runId='3103'),
                    comment(offer,attempt=True),comment(offer,attempt=2), comment(offer,approved=False),
                    comment(offer,expiresAt=h.wire_time(NOW-dt.timedelta(seconds=1))),
                    comment(offer,expiresAt=h.wire_time(NOW+dt.timedelta(minutes=16))),
                    dict(row,user={'id':42}),dict(row,updated_at=h.wire_time(NOW+dt.timedelta(seconds=1)))]:
            self.assertIsNone(h.select_comment([bad],offer,9,1254178,NOW))
        with self.assertRaises(h.Hold):
            h.select_comment([comment(offer,issue=8)],offer,9,1254178,NOW)
        with self.assertRaises(h.Hold):
            h.select_comment([row,dict(row,id=50)],offer,9,1254178,NOW)

    def test_refetch_changed_comment_is_not_consumed(self):
        e,i,_=envelope(); offer=offer_for(i,e)
        valid=comment(offer)
        changed=comment(offer,nativePreflightSha256='2'*64)
        def api(path):
            if path=='/issues/9':
                return dict(number=9,state='open')
            return changed if path=='/issues/comments/49' else [valid]
        with patch.object(h,'issue_time',return_value=NOW),self.assertRaisesRegex(h.Hold,'same-vm-approval-changed'):
            h.wait_for_approval(SimpleNamespace(get=api),offer,i)

    def test_missing_approval_expires_without_launch(self):
        e,i,_=envelope(); offer=offer_for(i,e)
        gh=SimpleNamespace(get=lambda path: dict(number=9,state='open') if path=='/issues/9' else [])
        with patch.object(h,'WAIT_SECONDS',0),self.assertRaisesRegex(h.Hold,'approval-window-expired'):
            h.wait_for_approval(gh,offer,i)

    def test_private_builder_uses_clean_env_and_kills_own_group_on_timeout(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            child=MagicMock(pid=12345)
            child.__enter__.return_value=child
            def popen(args,**kw):
                self.assertEqual(args[-3:],[h.BUILDER,root,'d'*64])
                self.assertEqual(kw['cwd'],root)
                self.assertTrue(kw['start_new_session'])
                self.assertEqual(set(kw['env']),{'PATH','HOME','TMPDIR','LANG','LC_ALL'})
                kw['stdout'].write(b'{"bounded":true}')
                return child
            with patch.dict(os.environ,{'GH_REHEARSAL_READ_TOKEN':'private','KUBECONFIG':'unrelated'}), \
                    patch.object(h.subprocess,'Popen',side_effect=popen),patch.object(h.os,'killpg') as stop:
                child.wait.return_value=0
                self.assertEqual(h.run_builder(root,'d'*64,8),(0,b'{"bounded":true}'))
                stop.assert_not_called()
                child.wait.side_effect=[subprocess.TimeoutExpired('synthetic',8),0]
                with self.assertRaisesRegex(h.Hold,'reconstruction-timed-out'):
                    h.run_builder(root,'d'*64,8)
                stop.assert_called_once_with(12345,h.signal.SIGKILL)

    def test_private_bundle_handoff_pins_receipt_zip_and_cleans_build_scratch(self):
        _,intent,_=envelope()
        files,inner,pins=bundle_fixture()
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            for body,snapshot,error in ((inner,build_receipt(pins),None),(inner+b'x',build_receipt(pins),'inner-bundle-digest-mismatch'),
                    (inner,{**build_receipt(pins),'generatedFilesVerified':74},'bundle-reconstruction-receipt-mismatch')):
                dest=root/'bundle'
                def build(work,closure,wait):
                    self.assertEqual(closure,intent['buildClosureSha256'])
                    self.assertGreater(wait,0)
                    self.assertLessEqual(wait,h.RECONSTRUCT_SECONDS)
                    h.write(work/h.BUNDLE_NAME,body)
                    return 0,h.json_bytes(snapshot)
                with patch.object(h,'run_builder',side_effect=build):
                    if error:
                        with self.assertRaisesRegex(h.Hold,error):
                            h.reconstruct_bundle(root,dest,pins,intent,h.time.monotonic()+30)
                        self.assertFalse(dest.exists())
                    else:
                        h.reconstruct_bundle(root,dest,pins,intent,h.time.monotonic()+30)
                        self.assertEqual((dest/'plan.json').read_bytes(),files['plan.json'])
                        h.shutil.rmtree(dest)
                    self.assertEqual(list(root.iterdir()),[])

    def test_zip_members_and_plan_bytes_checked_before_output(self):
        files,inner,pins=bundle_fixture()
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            h.unpack_bundle(inner,pins,root/'ok')
            self.assertEqual((root/'ok'/'plan.json').read_bytes(),files['plan.json'])
            buf=io.BytesIO()
            with zipfile.ZipFile(buf,'w') as z:
                meta=zipfile.ZipInfo('launch.py')
                meta.create_system=3
                meta.external_attr=((stat.S_IFLNK|0o777)<<16)
                z.writestr(meta,files['launch.py'])
                for name in files.keys()-{'launch.py'}:
                    z.writestr(name,files[name])
            for bad in (zipped([*files.items(),('../evil',b'x')]),buf.getvalue(),
                        zipped([(name,body+b'x' if name=='plan.json' else body) for name,body in files.items()])):
                with self.assertRaises(h.Hold):
                    h.unpack_bundle(bad,{**pins,'bundleSha256':h.digest(bad),'bundleBytes':len(bad)},root/'not-created')
                self.assertFalse((root/'not-created').exists())

    def test_denied_or_expired_setup_and_failed_rebuild_cannot_touch_runtime(self):
        for mode in ('denied','expired','failed-build'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as d:
                root=Path(d); e,i,p=envelope()
                stderr=io.StringIO()
                with patch.object(h,'require_native_runner'), \
                        patch.object(h,'require_setup_approval',side_effect=h.Hold('missing-approved-protected-environment-review') if mode=='denied' else None), \
                        patch.object(h,'SETUP_SECONDS',0 if mode=='expired' else h.SETUP_SECONDS), \
                        patch.object(h.shutil,'disk_usage',return_value=SimpleNamespace(free=20*1024**3)), \
                        patch.object(h,'run_builder',return_value=(1,h.json_bytes({'failure':'public-download-failed java-runtime redirect http 403'}))) as builder, \
                        patch.object(h,'prepare_helpers') as staging, patch.object(h,'run_cmd') as runtime, \
                        patch.object(h,'wait_for_approval') as approval, contextlib.redirect_stderr(stderr):
                    self.assertEqual(h.launch_rehearsal(object(),root,root/'evidence',e,p),1)
                    self.assertEqual(builder.call_count,int(mode=='failed-build'))
                    staging.assert_not_called(); runtime.assert_not_called(); approval.assert_not_called()
                receipt=h.decode((root/'evidence'/'receipt.json').read_bytes())
                self.assertFalse(receipt['rehearsalAttempted']); self.assertFalse(receipt['bundleReconstructed'])
                self.assertEqual('reconstructionDownloadFailure' in receipt,mode=='failed-build')

    def test_preinstalled_binary_requires_exact_executable_bytes(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            h.write(root/'wrong',b'same-version-different-build',0o700)
            h.write(root/'right',b'prior-runner-build',0o700)
            pin=h.digest(b'prior-runner-build')
            self.assertEqual(h.pinned_binary((root/'missing',root/'wrong',root/'right'),pin),(root/'right').resolve())
            with self.assertRaises(h.Hold):
                h.pinned_binary((root/'wrong',),pin)

    def test_setup_stages_only_missing_verified_helpers(self):
        # Synthetic Docker command responses, not calls against a live engine.
        pins={'dockerVersion':'28.0.4','helpers':[{'alias':alias,'manifest':'sha256:'+str(i)*64,
               'config':'sha256:'+str(i+3)*64} for i,alias in enumerate(h.HELPER_ALIASES,1)]}
        calls=[]
        matching = {row['alias']:row['config'] for row in pins['helpers']}
        expected_tags = {h.HELPER_ALIASES[row['alias']]+'@'+row['manifest']:row['config'] for row in pins['helpers']}
        cached=set()
        def execute(args, env, bound, capture=False):
            c=args[1:]; calls.append(c)
            if c[:2]==['ps','-aq'] or c[:3]==['volume','ls','-q']: stdout=b''
            elif c[:2]==['network','ls']: stdout=b'bridge 1\nhost 2\nnone 3\n'
            elif c[0]=='info':
                stdout=b'isolated\n' if c[-1]=='{{.ID}}' else h.json_bytes({'ID':'isolated','OSType':'linux','Architecture':'x86_64','ServerVersion':pins['dockerVersion'],'NCPU':6,'MemTotal':8*1024**3})
            elif c[:2]==['image','ls']: stdout='\n'.join(sorted(cached)).encode()
            elif c[:2]==['image','inspect']:
                actual = matching.get(c[-1],expected_tags.get(c[-1]))
                stdout = h.json_bytes([{'Id':actual,'Os':'linux','Architecture':'amd64'}])
            elif c[0]=='pull':
                self.assertIn(c[-1],expected_tags); stdout=b''
            elif c[:2]==['image','tag']:
                self.assertNotIn(c[-1],cached); cached.add(c[-1]); stdout=b''
            else: raise AssertionError('unexpected test command')
            return SimpleNamespace(returncode=0,stdout=stdout)
        with patch.object(h,'run_cmd',side_effect=execute):
            stage=lambda: h.prepare_helpers({'docker':'never-an-executable'},pins,{},remaining=lambda:100)
            stage()
            self.assertEqual(cached,set(matching))
            self.assertEqual(sum(c[0]=='pull' for c in calls),3)
            stage()
            self.assertEqual(sum(c[0]=='pull' for c in calls),3)
            # A drifting existing alias is not corrected or overwritten.
            matching[next(iter(cached))]='sha256:'+'0'*64
            with self.assertRaises(h.Hold):
                stage()
            self.assertEqual(sum(c[:2]==['image','tag'] for c in calls),3)

    def simulate_hosted_run(self, mode, *, approve=True, complete=True):
        e,i,p=envelope(mode=mode)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            scratch=root/'scratch'; scratch.mkdir()
            out=root/'evidence'
            tools={'docker':Path('/mock/docker'),'k3d':Path('/mock/k3d'),'kubectl':Path('/mock/kubectl')}
            tool_pins={'tools':{'k3d':'0'*64,'kubectl':'1'*64},'dockerVersion':'28.0.4'}
            def launch(args,env,timeout):
                self.assertNotIn('GH_REHEARSAL_READ_TOKEN',env)
                run=Path(args[args.index('--run-root')+1])
                if '--run-approved' in args:
                    self.assertEqual(mode,'rehearsal')
                    approval=Path(args[args.index('--approval')+1]).read_bytes()
                    decision=h.decode(approval)
                    receipt_hash=h.digest((run/'native-preflight.json').read_bytes())
                    self.assertEqual(decision['nativePreflightSha256'],receipt_hash)
                    self.assertEqual(set(decision),{'scope','attempt','approved','nativePreflightSha256','planSha256','expiresAt'})
                    h.write(run/'consumed.json',h.json_bytes({'nativePreflightSha256':receipt_hash,'approvalSha256':h.digest(approval),
                                                            'planSha256':p['planSha256']}))
                    (run/'capture').mkdir()
                    h.write(run/'capture'/'coverage.json',h.json_bytes(coverage_fixture(complete)))
                    h.write(run/'rehearsal.json',h.json_bytes({'scope':h.SCOPE,'planSha256':p['planSha256'],'attempt':1,
                            'timedWorkload':False,'releaseAcceptance':False,'captureComplete':complete,
                            'manifestDigestVerified':True,'cleanupVerified':True,'lastStage':'collect-six-generations',
                            'outcome':'rehearsal-passed' if complete else 'inconclusive'}))
                    return SimpleNamespace(returncode=0 if complete else 1)
                self.assertIn('--native-preflight',args)
                run.mkdir()
                evidence={'schemaVersion':1,'scope':h.SCOPE,'platform':'linux/amd64','planSha256':p['planSha256'],
                          'port':39639,'leaseNonce':'2'*32,'runRootSha256':'3'*64,'engineSha256':'4'*64,'dockerVersion':'28.0.4',
                          'inventorySha256':'5'*64,'toolSha256':{'docker':i['dockerBinarySha256'],**tool_pins['tools']},
                          'exclusiveEmpty':True,'releaseAcceptance':False}
                h.write(run/'native-preflight.json',h.json_bytes(evidence))
                return SimpleNamespace(returncode=0)
            def review(_gh, offer, _intent):
                self.assertEqual(mode,'rehearsal')
                self.assertEqual(offer['nativePreflightSha256'],h.digest((out/'native-preflight.json').read_bytes()))
                if not approve:
                    raise h.Hold('same-vm-approval-window-expired')
                return 49,{'approved':True,'expiresAt':h.wire_time(NOW+dt.timedelta(minutes=2)),**offer}
            gh=object()  # no artifact or optional download methods
            with patch.object(h,'require_native_runner'),patch.object(h,'require_setup_approval'), \
                    patch.object(h,'reconstruct_bundle'),patch.object(h,'components',return_value=(tools,tool_pins)), \
                    patch.object(h,'prepare_helpers'),patch.object(h,'run_cmd',side_effect=launch) as cli, \
                    patch.object(h.shutil,'disk_usage',return_value=SimpleNamespace(free=20*1024**3)), \
                    patch.object(h.socket,'socket'),patch.object(h,'wait_for_approval',side_effect=review), \
                    contextlib.redirect_stdout(io.StringIO()),contextlib.redirect_stderr(io.StringIO()):
                code=h.launch_rehearsal(gh,scratch,out,e,p)
                self.assertEqual(cli.call_count,2 if mode=='rehearsal' and approve else 1)
            stored=h.decode((out/'receipt.json').read_bytes())
            self.assertTrue(stored['bundleReconstructed'])
            self.assertEqual(stored['bundleTransport'],'same-vm-reconstruction')
            self.assertEqual(stored['nativePreflightSha256'],h.digest((out/'native-preflight.json').read_bytes()))
            captured=out/'capture-coverage.json'
            coverage=h.decode(captured.read_bytes()) if captured.exists() else None
            return code,stored,coverage

    def test_preflight_only_runs_no_rehearsal_and_child_env_has_no_token(self):
        code, r, coverage=self.simulate_hosted_run('preflight-only')
        self.assertEqual((code,r['outcome'],r['rehearsalAttempted'],coverage),(0,'preflight-only',False,None))

    def test_approval_must_be_consumed_and_six_generations_validated(self):
        for approve,complete,code,outcome in ((True,True,0,'rehearsal-passed'),(True,False,1,'inconclusive'),
                                              (False,True,1,'inconclusive')):
            with self.subTest(approve=approve,complete=complete):
                status,r,c=self.simulate_hosted_run('rehearsal',approve=approve,complete=complete)
                self.assertEqual((status,r['outcome'],r['rehearsalAttempted']),(code,outcome,approve))
                if approve:
                    self.assertEqual(r['approvalCommentId'],49)
                    self.assertEqual(c['coverageComplete'],complete)
                    self.assertNotIn('synthetic-private',h.json_bytes(c).decode())
                else:
                    self.assertIsNone(c)
                    self.assertNotIn('approvalCommentId',r)

    def test_coverage_rejects_ambiguous_and_contradictory_generations(self):
        for amend in ({'files':2},{'lost':1},{'partialTail':True},{'frameCount':True}):
            report=coverage_fixture(True)
            report['slots'][0]['generations'][0].update(amend)
            with self.assertRaises(h.Hold):
                h.summarized_coverage(h.json_bytes(report))


if __name__ == '__main__':
    unittest.main()
