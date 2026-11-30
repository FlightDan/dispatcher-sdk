"""Offline response parsing only; no provider, network, or SDK execution."""
import unittest
import json

from scripts.g06_stream_observer import ChatSSEObservation


class StreamObservationTests(unittest.TestCase):
    def observe(self, chunks, status=200, content_type='text/event-stream'):
        observer = ChatSSEObservation(status, content_type)
        for chunk in chunks:
            observer.feed(chunk)
        observer.eof()
        return observer.snapshot()

    def test_chunk_boundaries_and_private_content(self):
        body = b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"private answer"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'
        for size in (1, 7, len(body)):
            with self.subTest(size=size):
                facts = self.observe([body[i:i + size] for i in range(0, len(body), size)])
                self.assertTrue(facts['complete_model_response'])
                self.assertNotIn('private answer', repr(facts))

    def test_errors_empty_incomplete_unsupported_and_malformed_fail_closed(self):
        valid = b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'
        cases = [b'', b'data: [DONE]\n\n', valid[:-1],
                 b'data: {"error":{"message":"secret"}}\n\ndata: [DONE]\n\n',
                 b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}\ndata: [DONE]\n\n',
                 b'data: {"choices":[],"choices":[]}\n\ndata: [DONE]\n\n',
                 valid + b'data: {}\n\n', b'data: {"choices": [\n\ndata: [DONE]\n\n']
        for case in cases:
            with self.subTest(case=case):
                self.assertFalse(self.observe([case] if case else [])['complete_model_response'])
        self.assertFalse(self.observe([valid], status=500)['complete_model_response'])
        self.assertFalse(self.observe([valid], content_type='application/json')['complete_model_response'])

    def test_bounded_and_double_eof_fail_closed(self):
        observer = ChatSSEObservation(200, 'text/event-stream')
        observer.feed(b'x' * (observer.MAX_LINE + 1))
        observer.eof()
        self.assertFalse(observer.snapshot()['complete_model_response'])
        self.assertEqual(observer._buffer, bytearray())
        observer = ChatSSEObservation(200, 'text/event-stream')
        observer.feed(b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
        observer.eof()
        self.assertTrue(observer.snapshot()['complete_model_response'])
        observer.eof()
        self.assertFalse(observer.snapshot()['complete_model_response'])

    def test_terminal_must_match_text_choice_and_be_normal(self):
        text = b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"x"}}]}\n\n'
        terminal = (b'data: {"id":"completion","object":"chat.completion.chunk","choices":[{"index":0,'
                    b'"delta":{},"finish_reason":"stop"}]}\n\n')
        done = b'data: [DONE]\n\n'
        self.assertTrue(self.observe([text, terminal, done])['complete_model_response'])
        for tail in (done, terminal.replace(b'stop', b'length') + done,
                     terminal.replace(b'stop', b'error') + done,
                     terminal.replace(b'stop', b'unknown') + done,
                     terminal.replace(b'"index":0', b'"index":1') + done,
                     terminal + text + done):
            with self.subTest(tail=tail):
                self.assertFalse(self.observe([text, tail])['complete_model_response'])

    def test_single_tool_call_requires_complete_identity_arguments_and_matching_finish(self):
        def event(delta, finish=None):
            value = {'id': 'completion', 'object': 'chat.completion.chunk', 'choices': [
                {'index': 0, 'delta': delta, 'finish_reason': finish}]}
            return b'data: ' + json.dumps(value).encode() + b'\n\n'
        initial = {'tool_calls': [{'index': 0, 'id': 'call_123', 'type': 'function',
                                   'function': {'name': 'agent_group_open', 'arguments': '{"secret":'}}]}
        continuation = {'tool_calls': [{'index': 0, 'function': {'arguments': '"private"}'}}]}
        done = b'data: [DONE]\n\n'
        facts = self.observe([event(initial), event(continuation), event({}, 'tool_calls'), done])
        self.assertTrue(facts['complete_model_response'])
        self.assertNotIn('private', repr(facts))
        invalid = [
            [event(initial), event({}, 'tool_calls'), done],
            [event(initial), event(continuation), event({}, 'stop'), done],
            [event(initial), event(continuation), event({}, 'length'), done],
            [event(initial), event(continuation), done],
            [event(initial), event({'tool_calls': [{'index': 1, 'function': {'arguments': '0}'}}]}),
             event({}, 'tool_calls'), done],
            [event({'tool_calls': [{'index': 0, 'type': 'function',
                                    'function': {'name': 'f', 'arguments': '{}'}}]}),
             event({}, 'tool_calls'), done],
            [event(initial), event({'tool_calls': [{'index': 0, 'function': {'arguments': 'x' * 16385}}]}),
             event({}, 'tool_calls'), done],
        ]
        for chunks in invalid:
            with self.subTest(chunks=chunks):
                self.assertFalse(self.observe(chunks)['complete_model_response'])

    def test_completion_id_is_present_bounded_and_consistent_in_every_chunk(self):
        content = (b'data: {"id":"completion","object":"chat.completion.chunk",'
                   b'"choices":[{"index":0,"delta":{"content":"x"}}]}\n\n')
        terminal = (b'data: {"id":"completion","object":"chat.completion.chunk",'
                    b'"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n')
        usage = b'data: {"id":"completion","object":"chat.completion.chunk","choices":[]}\n\n'
        done = b'data: [DONE]\n\n'
        self.assertTrue(self.observe([content, terminal, usage, done])['complete_model_response'])
        for invalid in (content.replace(b'"id":"completion",', b''),
                        content.replace(b'"completion"', b'""'),
                        content.replace(b'"completion"', b'"' + b'a' * 257 + b'"')):
            self.assertFalse(self.observe([invalid, terminal, done])['complete_model_response'])
        self.assertFalse(self.observe([content, terminal.replace(b'"id":"completion"', b'"id":"other"'), done])
                         ['complete_model_response'])
        self.assertFalse(self.observe([content, terminal, usage.replace(b'"id":"completion"', b'"id":"other"'), done])
                         ['complete_model_response'])


if __name__ == '__main__':
    unittest.main()
