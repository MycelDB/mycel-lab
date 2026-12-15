import io
import json
import tarfile
import tempfile
import traceback
import unittest
import urllib.error
from contextlib import nullcontext
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import assemble_oci as oci
import build_io as transport
import build_only as job


def canonical(obj):
    return json.dumps(obj,sort_keys=True,separators=(',',':')).encode()


def descriptor(kind, body, **kwargs):
    return {'mediaType':kind,'digest':'sha256:'+transport.sha(body),'size':len(body),**kwargs}


def gzipped(entries):
    stream=io.BytesIO()
    with tarfile.open(fileobj=stream,mode='w:gz') as t:
        for name,link in entries:
            entry=tarfile.TarInfo(name)
            if link is not None:
                entry.type=tarfile.SYMTYPE
                entry.linkname=link
            t.addfile(entry)
    return stream.getvalue()


class BuildOnlyTests(unittest.TestCase):
    def test_github_requires_first_attempt_reviewed_native_main(self):
        rev='a'*40
        env={'RUNNER_ENVIRONMENT':'github-hosted','RUNNER_OS':'Linux','RUNNER_ARCH':'X64','ImageOS':'ubuntu24',
             'GITHUB_REPOSITORY':job.REPO,'GITHUB_REF':'refs/heads/main','GITHUB_EVENT_NAME':'workflow_dispatch',
             'GITHUB_RUN_ATTEMPT':'1','GITHUB_WORKFLOW_REF':f'{job.REPO}/{job.WORKFLOW}@refs/heads/main',
             'REVIEWED_WORKFLOW_REVISION':rev,'GITHUB_SHA':rev,'GITHUB_WORKFLOW_SHA':rev,
             'REVIEWED_RUNNER_IMAGE':'20261122.23.1','ImageVersion':'20261122.23.1'}
        with patch.object(job.platform,'system',return_value='Linux'),patch.object(job.platform,'machine',return_value='x86_64'):
            self.assertEqual(job.check_host(False,env),'linux-amd64')
            for key,val in [('RUNNER_ENVIRONMENT','self-hosted'),('RUNNER_ARCH','ARM64'),('GITHUB_RUN_ATTEMPT','2'),
                            ('GITHUB_REF','refs/heads/develop'),('GITHUB_EVENT_NAME','pull_request'),('GITHUB_SHA','b'*40),
                            ('ImageVersion','20261123.1.0')]:
                with self.subTest(key=key), self.assertRaises(transport.Refused):
                    job.check_host(False,dict(env,**{key:val}))

    def test_tar_check_rejects_unsafe_names_types_and_links(self):
        job.safe_archive_top(gzipped([('top/a',None),('top/bin/alias','../a')]),'top')
        for member in [('wrong/file',None),('/top/file',None),('top/../other',None),('top/escaped','../stderr'),
                       ('top/bin/java','/tmp/java')]:
            with self.subTest(member=member),self.assertRaises(transport.Refused):
                job.safe_archive_top(gzipped([member]),'top')
        with self.assertRaises(transport.Refused):
            job.safe_archive_top(gzipped([('top/a',None),('top/a',None)]),'top')

    def test_manifest_scope_and_digest_refuse_drift(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            data=root/'plan.json'; data.write_bytes(b'original')
            manifest=canonical({'plan.json':transport.sha(b'original')})
            (root/'closure.json').write_bytes(manifest)
            with patch.object(job,'ROOT',root):
                self.assertEqual(job.verify_closure(transport.sha(manifest)),json.loads(manifest))
                with self.assertRaises(transport.Refused):
                    job.verify_closure('1'*64)
                data.write_bytes(b'modified')
                with self.assertRaises(transport.Refused):
                    job.verify_closure(transport.sha(manifest))
                data.unlink()
                data.symlink_to('/dev/null')
                with self.assertRaises(transport.Refused):
                    job.verify_closure(transport.sha(manifest))

    def test_tool_download_digest_and_redirect_allowlist(self):
        stage=transport.DownloadStage.JAVA
        with patch.object(transport,'request',side_effect=[(None,'https://CDN.example.invalid/x'),(b'good',None)]) as read:
            self.assertEqual(transport.fetch_public('https://tools.example.invalid/a',transport.sha(b'good'),500,
                                                   {'tools.example.invalid','cdn.example.invalid'},stage=stage),b'good')
            self.assertTrue(all(call.args[1]=={} and call.kwargs['stage']==stage for call in read.call_args_list))
            self.assertEqual([call.kwargs['hop'] for call in read.call_args_list],
                             [transport.DownloadHop.ORIGIN,transport.DownloadHop.REDIRECT])
        with patch.object(transport,'request',return_value=(None,'https://bad.example.invalid/')):
            with self.assertRaisesRegex(transport.Refused,'unexpected-tool-download-host'):
                transport.fetch_public('https://tools.example.invalid/a','e'*64,500,{'tools.example.invalid'},stage=stage)
        with patch.object(transport,'request',return_value=(b'unpinned',None)):
            with self.assertRaisesRegex(transport.Refused,'tool-sha256-mismatch'):
                transport.fetch_public('https://tools.example.invalid/a','e'*64,500,{'tools.example.invalid'},stage=stage)

    def test_http_error_reports_only_reviewed_stage_hop_and_status(self):
        url='https://downloads.example.invalid/layer?sig=never-render-url-secret'
        headers=Message()
        headers['X-Provider-Message']='never-render-response-header'
        err=urllib.error.HTTPError(url,429,'never-render-provider-reason',headers,io.BytesIO(b'never-render-response-body'))
        bearer={'Authorization':'Bearer never-render-authorization'}
        with patch.object(transport.HTTP,'open',side_effect=err):
            try:
                transport.request(url,bearer,2048,stage=transport.DownloadStage.LAYER,hop=transport.DownloadHop.REDIRECT)
            except transport.Refused as refused:
                self.assertEqual(str(refused),'public-download-failed base-amd64-layer redirect http 429')
                printed=''.join(traceback.format_exception(type(refused),refused,refused.__traceback__))
                self.assertNotIn('never-render-',printed)
            else:
                self.fail('HTTP 429 was not refused')

    def test_http_shape_keeps_redirect_semantics_and_refuses_non_200(self):
        origin='https://downloads.example.invalid/package'
        signed='https://storage.example.invalid/object?sig=signed-url-secret'
        headers=Message()
        headers['Location']=signed
        redirect=urllib.error.HTTPError(origin,307,'Temporary Redirect',headers,io.BytesIO())
        denial=urllib.error.HTTPError(signed,403,'Access denied',Message(),io.BytesIO())
        with patch.object(transport.HTTP,'open',side_effect=[redirect,denial]) as open_request:
            with self.assertRaises(transport.Refused) as error:
                transport.fetch_public(origin,'e'*64,4096,{'downloads.example.invalid','storage.example.invalid'},
                                       stage=transport.DownloadStage.JAVA)
            self.assertEqual(str(error.exception),'public-download-failed java-runtime redirect http 403')
            self.assertEqual(open_request.call_count,2)
        # urllib may return HTTP 206 instead of raising HTTPError. It is still refused.
        with patch.object(transport.HTTP,'open',return_value=nullcontext(SimpleNamespace(status=206))):
            with self.assertRaises(transport.Refused) as error:
                transport.request(origin,{},4096,stage=transport.DownloadStage.GO)
            self.assertEqual(str(error.exception),'public-download-failed go-toolchain origin http 206')
        self.assertEqual(str(transport.refused_status(transport.DownloadStage.TOKEN,transport.DownloadHop.ORIGIN,
                                                     'provider text')),'public-download-failed registry-token origin http unknown')

    def test_registry_reads_only_pinned_amd64_objects_and_drops_bearer(self):
        config=b'pinned-config'
        layers=[str(i).encode() for i in range(5)]
        descriptors=[descriptor(oci.LAYER,row) for row in layers]
        cfg=descriptor(oci.CONFIG,config)
        manifest=canonical({'mediaType':oci.MANIFEST,'schemaVersion':2,'config':cfg,'layers':descriptors})
        amd=descriptor(oci.MANIFEST,manifest,platform={'os':'linux','architecture':'amd64'})
        index=canonical({'mediaType':oci.INDEX,'schemaVersion':2,'manifests':[amd, {'platform':{'os':'linux','architecture':'arm64'}}]})
        archive={row['digest']:blob for row,blob in zip([cfg,*descriptors],[config,*layers])}
        manifests={'sha256:'+transport.sha(index):index,amd['digest']:manifest}
        records=[]
        def read(url, headers, limit, *, stage, hop=transport.DownloadHop.ORIGIN):
            records.append((stage,hop))
            if url==transport.TOKEN_URL:
                self.assertEqual(headers,{})
                self.assertEqual(stage,transport.DownloadStage.TOKEN)
                return b'{"token":"synthetic.pull-only"}',None
            pg=url.split('/')[-1]
            if url.startswith(transport.REGISTRY):
                self.assertEqual(hop,transport.DownloadHop.ORIGIN)
                self.assertEqual(headers['Authorization'],'Bearer synthetic.pull-only')
                if '/manifests/' in url:
                    return manifests[pg],None
                self.assertIn(pg,archive)
                return None,'https://production.cloudfront.docker.com/object/'+pg
            self.assertEqual(headers,{})
            self.assertEqual(hop,transport.DownloadHop.REDIRECT)
            self.assertEqual(limit,len(archive[pg]))
            return archive[pg],None
        with patch.object(transport,'request',side_effect=read),patch.object(oci,'BASE_INDEX','sha256:'+transport.sha(index)), \
             patch.object(oci,'BASE_AMD64',amd['digest']),patch.object(oci,'BASE_CONFIG',cfg['digest']):
            actual=transport.registry_objects()
            self.assertEqual(len(actual),8)
            stages=transport.DownloadStage
            self.assertEqual([stage for stage,_ in records],
                             [stages.TOKEN,stages.INDEX,stages.MANIFEST,stages.CONFIG,stages.CONFIG]+[stages.LAYER]*10)
            archive[cfg['digest']]=b'x'*len(config)
            with self.assertRaises(transport.Refused):
                transport.registry_objects()

    def test_no_cluster_or_publish_step(self):
        text=(job.ROOT.parent/'workflows/amd64-restart-capture-build-only.yml').read_text()
        self.assertIn('workflow_dispatch:',text)
        self.assertIn('contents: read',text)
        self.assertIn('persist-credentials: false',text)
        self.assertNotIn('upload-artifact',text)
        self.assertNotIn('id-token:',text)
        self.assertNotIn('secrets.',text)
        self.assertNotIn('pull_request:',text)
        self.assertNotIn('--confirm-destructive',text)


if __name__=='__main__':
    unittest.main()
