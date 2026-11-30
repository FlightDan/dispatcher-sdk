"""Real proxy and budget ledger, local synthetic provider; not G15 acceptance."""
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest

from dispatcher_sdk.agents.application import AgentApp, _InvocationContext
from dispatcher_sdk.agents.proxy import MeteredProxy
from dispatcher_sdk.agents.token_budget import UsageFact, prepare_request
from dispatcher_sdk.application_budget import ApplicationBudget


USAGE = b'{"object":"chat.completion","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}'
COMPLETION = b'data: {"id":"completion-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
USAGE_EVENT = b'data: {"id":"completion-1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}\n\n'
STREAM = COMPLETION + USAGE_EVENT + b'data: [DONE]\n\n'


class TokenUsageTests(unittest.TestCase):
    def test_usage_without_finished_completion_stays_unknown(self):
        for body in (USAGE_EVENT + b'data: [DONE]\n\n',
                     STREAM.replace(b'"finish_reason":"stop"', b'"finish_reason":null'),
                     STREAM.replace(b'"index":0', b'"index":true'),
                     STREAM.replace(b'"object":"chat.completion.chunk"', b'"object":"other"'),
                     COMPLETION + STREAM,
                     STREAM.replace(b'"id":"completion-1",', b''),
                     COMPLETION + USAGE_EVENT.replace(b'completion-1', b'completion-2') + b'data: [DONE]\n\n'):
            meter = UsageFact('openai-compatible', True, 20)
            meter.feed(body)
            self.assertIsNone(meter.finish())

    def test_tool_only_completion_can_settle(self):
        meter = UsageFact('openai-compatible', True, 20)
        meter.feed(STREAM.replace(b'"finish_reason":"stop"', b'"finish_reason":"tool_calls"'))
        self.assertEqual(meter.finish(), 8)

    def test_stream_usage_at_every_byte_boundary(self):
        anthropic = (b'data: {"type":"message_start","message":{"usage":{"input_tokens":2,"cache_creation_input_tokens":3,"cache_read_input_tokens":1,"output_tokens":1}}}\n\n'
                     b'data: {"type":"message_delta","usage":{"output_tokens":4}}\n\n'
                     b'data: {"type":"message_stop"}\n\n')
        for provider, body, expected in [('openai-compatible', STREAM, 8), ('anthropic', anthropic, 10)]:
            for boundary in range(len(body)+1):
                meter = UsageFact(provider, True, 20)
                meter.feed(body[:boundary])
                meter.feed(body[boundary:])
                self.assertEqual(meter.finish(), expected)

    def test_incomplete_conflicting_invalid_and_oversized_usage_stays_unknown(self):
        bad = [STREAM.replace(b'data: [DONE]\n\n', b''), STREAM+STREAM,
               STREAM.replace(b'"total_tokens":8', b'"total_tokens":7'),
               STREAM.replace(b'"prompt_tokens":5', b'"prompt_tokens":true'),
               STREAM.replace(b'"prompt_tokens":5', b'"prompt_tokens":5,"prompt_tokens":5'),
               b'data: []\n\ndata: [DONE]\n\n', STREAM[:-1], b'x'*1048577]
        for body in bad:
            meter = UsageFact('openai-compatible', True, 20)
            meter.feed(body)
            self.assertIsNone(meter.finish())
        meter = UsageFact('openai-compatible', False, 7)
        meter.feed(USAGE)
        self.assertIsNone(meter.finish())

    def test_request_is_bound_to_model_output_and_single_completion(self):
        policy = {'request_limit': 10, 'output_limit': 4}
        body, streaming = prepare_request(b'{"model":"model","max_tokens":100,"stream":true}',
            model='model', provider='openai-compatible', policy=policy, path='/chat/completions')
        value = json.loads(body)
        self.assertTrue(streaming)
        self.assertEqual(value['max_tokens'], 4)
        self.assertTrue(value['stream_options']['include_usage'])
        for raw in [b'{"model":"other"}', b'{"model":"model","n":2}']:
            with self.assertRaises(ValueError):
                prepare_request(raw, model='model', provider='openai-compatible', policy=policy, path='/chat/completions')

    def test_nonstream_error_and_missing_success_envelope_stay_unknown(self):
        for provider, value in [
            ('openai-compatible', dict(json.loads(USAGE), error={'message':'failed'})),
            ('openai-compatible', {'usage':{'prompt_tokens':0,'completion_tokens':0}}),
            ('anthropic', {'type':'error','usage':{'input_tokens':0,'output_tokens':0}}),
        ]:
            meter=UsageFact(provider,False,10)
            meter.feed(json.dumps(value).encode())
            self.assertIsNone(meter.finish())
        meter=UsageFact('anthropic',False,10)
        meter.feed(b'{"type":"message","role":"assistant","content":[],"usage":{"input_tokens":2,"output_tokens":3}}')
        self.assertEqual(meter.finish(),5)


class _Rows:
    def __init__(self, rows):
        self.rows = {row['invocation_id']: row for row in rows}
    def get(self, identity):
        return self.rows[identity]


class TokenProxyTests(unittest.TestCase):
    def case(self, *, allowance=15, leaf_limit=15, body=USAGE, streaming=False, truncated=False):
        received = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_POST(self):
                received.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)+(10 if truncated else 0)))
                self.end_headers()
                self.wfile.write(body)
                self.close_connection = True
        upstream = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        upstream.daemon_threads = True
        worker = threading.Thread(target=upstream.serve_forever)
        worker.start()
        proxy = None
        with tempfile.TemporaryDirectory() as directory:
            try:
                app = AgentApp.__new__(AgentApp)
                app.budget = ApplicationBudget(Path(directory)/'budget.db')
                deadline = time.time()+20
                rows = [{'run_id': 'run', 'invocation_id': name, 'parent_invocation_id': parent,
                         'deadline': deadline, 'config': {'budget': {'tokens': limit}}}
                        for name, parent, limit in [('root', None, allowance), ('leaf', 'root', leaf_limit)]]
                app.store = _Rows(rows)
                owners = ['agents', 'invocation:root', 'invocation:leaf']
                for owner, limit in zip(owners, [allowance, allowance, leaf_limit]):
                    app.budget.create('run', owner, 'tokens', allowance=limit, deadline=deadline)
                    app.budget.create('run', owner, 'model_turns', allowance=10, deadline=deadline)
                context = _InvocationContext.__new__(_InvocationContext)
                context.app, context.row = app, rows[-1]
                context._lock, context._turn = threading.RLock(), 0
                context.cancelled = lambda: False
                context.kernel_context = SimpleNamespace(lease=SimpleNamespace(fence=1))
                proxy = MeteredProxy('http://127.0.0.1:'+str(upstream.server_port), 'private', context,
                    deadline, token_policy={'request_limit':10,'output_limit':4}, token_model='model')
                statuses=[]
                for _ in range(2):
                    client=http.client.HTTPConnection('127.0.0.1', proxy._server.server_port, timeout=5)
                    try:
                        client.request('POST','/chat/completions',json.dumps({'model':'model','stream':streaming}),
                                       {'Authorization':'Bearer '+proxy.token})
                        response=client.getresponse()
                        statuses.append(response.status)
                        response.read()
                    finally:
                        client.close()
                    # The ledger must settle before asserting second admission;
                    # proxy.close joins the owned request only at end of case.
                    until=time.monotonic()+2
                    while len(received) and app.budget.inspect('run','agents','tokens')['admission_blocked'] and time.monotonic()<until:
                        time.sleep(.005)
                proxy.close()
                snapshots=[app.budget.inspect('run', owner, 'tokens') for owner in owners]
                return statuses, received, snapshots
            finally:
                if proxy is not None:
                    proxy.close()
                upstream.shutdown()
                upstream.server_close()
                worker.join(2)

    def test_actual_usage_settles_all_ancestors_then_blocks_before_second_send(self):
        statuses, received, snapshots=self.case()
        self.assertEqual(statuses,[200,429])
        self.assertEqual(len(received),1)
        self.assertEqual(received[0]['max_tokens'],4)
        for value in snapshots:
            self.assertEqual((value['spent'],value['reserved'],value['unknown_count']),(8,0,0))

    def test_stream_usage_settles_only_after_terminal(self):
        statuses, received, snapshots=self.case(body=STREAM,streaming=True)
        self.assertEqual(statuses,[200,429])
        self.assertEqual(len(received),1)
        self.assertEqual(snapshots[0]['spent'],8)

    def test_missing_terminal_and_incomplete_http_framing_keep_unknown(self):
        for body, streaming, truncated in [(STREAM[:-14], True, False), (USAGE, False, True)]:
            statuses, received, snapshots=self.case(body=body,streaming=streaming,truncated=truncated)
            self.assertEqual(statuses,[200,429])
            self.assertEqual(len(received),1)
            for value in snapshots:
                self.assertEqual(value['spent'],0)
                self.assertEqual(value['unknown_count'],1)
                self.assertEqual(value['reserved'],10)

    def test_descendant_insufficient_means_zero_upstream_and_zero_ancestor_charge(self):
        statuses, received, snapshots=self.case(leaf_limit=9)
        self.assertEqual(statuses,[429,429])
        self.assertFalse(received)
        for value in snapshots:
            self.assertEqual((value['spent'],value['reserved']),(0,0))

    def test_provider_error_with_usage_keeps_full_reservation(self):
        body=json.dumps(dict(json.loads(USAGE),error={'message':'failed'})).encode()
        statuses,received,snapshots=self.case(body=body)
        self.assertEqual(statuses,[200,429])
        self.assertEqual(len(received),1)
        for value in snapshots:
            self.assertEqual((value['spent'],value['reserved'],value['unknown_count']),(0,10,1))

    def test_usage_only_framed_stream_keeps_full_reservation(self):
        statuses, received, snapshots = self.case(
            body=USAGE_EVENT + b'data: [DONE]\n\n', streaming=True)
        self.assertEqual(statuses, [200, 429])
        self.assertEqual(len(received), 1)
        for value in snapshots:
            self.assertEqual((value['spent'], value['reserved'], value['unknown_count']), (0, 10, 1))

class TokenPolicyTests(unittest.TestCase):
    @staticmethod
    def adapter(*, revision='token-v1', unavailable=None):
        from dispatcher_sdk.agents.opencode import OpenCodeAdapter
        return OpenCodeAdapter(provider_config={'provider': {
            'npm':'@ai-sdk/openai-compatible',
            'options':{'baseURL':'http://127.0.0.1:9/v1','apiKey':'synthetic'},
            'models':{name:{'name':name, 'token_budget':{'request_limit':limit,'output_limit':4},
                            'variants':{'deep':{'reasoningEffort':'high'}}}
                      for name,limit in [('primary',10),('fallback',20)]}}},
            host_tools_revision=revision,unavailable_models=unavailable)

    def test_bound_and_reasoning_variant_follow_selected_fallback(self):
        settings={'runtime':{'model':'provider/primary','fallbacks':['provider/fallback'],'reasoning':'deep'}}
        adapter=self.adapter(unavailable=['provider/primary'])
        self.assertEqual(adapter.token_budget_policy(settings),{'request_limit':20,'output_limit':4})
        adapter.validate_configuration(settings)

    def test_missing_bound_on_any_fallback_is_rejected(self):
        from dispatcher_sdk.agents.opencode import OpenCodeUnsupportedBudgetError
        adapter=self.adapter()
        adapter.provider_config['provider']['models']['fallback'].pop('token_budget')
        with self.assertRaises(OpenCodeUnsupportedBudgetError):
            adapter.token_budget_policy({'runtime':{'model':'provider/primary','fallbacks':['provider/fallback']}})

    def test_unbounded_child_still_inherits_ancestor_token_scope(self):
        app=AgentApp.__new__(AgentApp)
        rows=[{'invocation_id':'root','parent_invocation_id':None,'config':{'budget':{'tokens':100}}},
              {'invocation_id':'child','parent_invocation_id':'root','config':{'budget':{'tokens':None}}}]
        app.store=_Rows(rows)
        self.assertEqual(app._token_scopes(rows[-1]),['agents','invocation:root'])

    def test_anthropic_final_cumulative_input_and_output_are_counted(self):
        body=(b'data: {"type":"message_start","message":{"usage":{"input_tokens":2,"output_tokens":1}}}\n\n'
              b'data: {"type":"message_delta","usage":{"input_tokens":4,"output_tokens":3}}\n\n'
              b'data: {"type":"message_delta","usage":{"input_tokens":5,"output_tokens":4}}\n\n'
              b'data: {"type":"message_stop"}\n\n')
        meter=UsageFact('anthropic',True,10)
        meter.feed(body)
        self.assertEqual(meter.finish(),9)
        meter=UsageFact('anthropic',True,10)
        meter.feed(body.replace(b'"input_tokens":5',b'"input_tokens":3'))
        self.assertIsNone(meter.finish())

    def test_custom_adapter_policy_cannot_grant_send_authority(self):
        from dispatcher_sdk.agents.application import UnsupportedAgentConfiguration
        from dispatcher_sdk.agents.defaults import agent_defaults
        from dispatcher_sdk.agents import ApplicationSpec
        app=AgentApp.__new__(AgentApp)
        app.adapter=SimpleNamespace(token_budget_policy=lambda config:{'request_limit':10,'output_limit':4})
        app._read_host_tools_revision=lambda:None
        app._runtime_host_tools_revision=None
        app.task_instances=SimpleNamespace(enabled=lambda config:False)
        app.spec=ApplicationSpec({'worker':{}},defaults={'runtime':{'model':'provider/model'}})
        config=agent_defaults()
        config['budget']['tokens']=100
        with self.assertRaisesRegex(UnsupportedAgentConfiguration,'SDK-owned OpenCode proxy'):
            app._validate_executable(config)
