"""SDK retry through a real native guard after an injected mkdir failure."""
import errno
import os
from pathlib import Path
import socket
import sys
import unittest
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import patch

from dispatcher_sdk.agents import AgentApp, ApplicationSpec
from dispatcher_sdk.agents import opencode
from tests._acceptance_evidence import retained_directory


@unittest.skipUnless(sys.platform.startswith('linux'), 'Linux native guard required')
class OpenCodeWorkdirRetryTests(unittest.TestCase):
    def test_completed_mkdir_with_transient_error_retries_same_effect(self):
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
        except OSError as exc:
            self.skipTest('loopback unavailable: ' + str(exc))
        root = retained_directory('opencode-workdir-retry-')
        fake = Path(root, 'fake-opencode')
        fake.write_text('#!' + sys.executable + '\n' + '''
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
class Handler(BaseHTTPRequestHandler):
 def log_message(self,*args): pass
 def reply(self,value):
  body=json.dumps(value).encode(); self.send_response(200); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
 def do_GET(self): self.reply({'healthy':True,'version':'fixture'})
 def do_POST(self):
  self.rfile.read(int(self.headers.get('Content-Length',0)))
  self.reply({'id':'fixture-session'} if self.path=='/session' else {'parts':[{'type':'text','text':'OK'}]})
server=HTTPServer(('127.0.0.1',0),Handler)
print('opencode server listening on http://127.0.0.1:'+str(server.server_address[1]),flush=True)
server.serve_forever()
''', encoding='utf-8')
        fake.chmod(0o700)
        original = opencode._prepare_native_workdir

        class Adapter:
            def __init__(self):
                self.native = opencode.OpenCodeAdapter()
                self.requests = []
                self.created = None

            def capabilities(self):
                return {'technical_retries': 'verified_native_prelaunch', 'resume': True}

            def execute(self, request, context):
                self.requests.append((request.invocation_id, request.deadline,
                                      context.kernel_context.lease.execution_id,
                                      context.kernel_context.lease.fence))
                proxy = SimpleNamespace(base_url='http://127.0.0.1:1', token='fixture')
                if len(self.requests) == 1:
                    def completed_then_failed(work):
                        original(work)
                        self.created = work
                        raise OSError(errno.EAGAIN, 'injected transient mkdir error')
                    with patch.object(opencode, '_prepare_native_workdir', completed_then_failed):
                        return self.native._execute_metered(request, context, str(fake), 'fixture', 'model',
                                                           proxy, '@ai-sdk/openai-compatible')
                return self.native._execute_metered(request, context, str(fake), 'fixture', 'model',
                                                   proxy, '@ai-sdk/openai-compatible')

        adapter = Adapter()
        spec = ApplicationSpec({'worker': {'recovery': {'technical_retries': 1}}},
            defaults={'runtime': {'model': 'fixture/model'},
                      'budget': {'seconds': 40, 'agent_calls': 5, 'model_turns': 5}})
        with closing(AgentApp(spec, state_dir=Path(root, 'state'), adapter=adapter)) as app:
            app.start()
            item = app.worker('input', request_id='workdir-retry')
            self.assertEqual(item.run.wait(30), 'OK')
            self.assertEqual(len(adapter.requests), 2)
            self.assertEqual(adapter.requests[0], adapter.requests[1])
            self.assertTrue(adapter.created.is_dir())
            row = app.store.get(item.invocation_id)
            self.assertEqual(row['result']['value']['metadata']['technical_retries'], 1)
            records = app.native_ownership.for_invocation(item.invocation_id)
            self.assertEqual([record['state'] for record in records], ['not_launched', 'cleaned'])
            self.assertEqual(records[1]['receipt']['tree_cleanup'], 'confirmed')
            effect = app.runtime.kernel.get_effect('runtime:' + item.invocation_id)
            self.assertEqual(effect.state, 'committed')
            self.assertEqual(records[0]['execution_id'], effect.execution_id)
            self.assertEqual(records[0]['fence'], effect.fence)
            self.assertEqual(item.run.usage['agent_calls']['spent'], 1)


if __name__ == '__main__':
    unittest.main()
