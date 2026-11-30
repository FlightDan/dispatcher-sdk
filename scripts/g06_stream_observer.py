"""Bounded offline building block for a private verifier response observer.

Only OpenAI-compatible chat-completion SSE with nonempty text or a single
complete function call is recognized. The caller must separately prove response ownership, delivery and
quiescence. Unsupported formats, errors and incomplete streams fail closed.
Never persist or return raw provider data.
"""
import json


class ChatSSEObservation:
    MAX_LINE = 65536
    MAX_BYTES = 4 * 1024 * 1024
    MAX_EVENTS = 4096
    MAX_ARGUMENT_BYTES = 16384

    def __init__(self, status, content_type):
        self._buffer = bytearray()
        self._bytes = 0
        self._events = 0
        self._content = False
        self._choice_finished = False
        self._tool = False
        self._tool_id = False
        self._tool_type = False
        self._tool_name = False
        self._arguments = ''
        self._arguments_seen = False
        self._model_output = False
        self._completion_id = None
        self._done = False
        self._await_blank = False
        self._finished = False
        self._failed = not (type(status) is int and status == 200 and type(content_type) is str
                            and content_type.split(';', 1)[0].strip().lower() == 'text/event-stream')

    def _fail(self):
        self._failed = True
        self._buffer.clear()
        self._arguments = ''
        self._completion_id = None

    def feed(self, chunk):
        if self._failed:
            return
        if self._finished or type(chunk) is not bytes or not chunk:
            self._fail()
            return
        self._bytes += len(chunk)
        if self._bytes > self.MAX_BYTES:
            self._fail()
            return
        self._buffer.extend(chunk)
        while b'\n' in self._buffer:
            index = self._buffer.index(b'\n')
            if index > self.MAX_LINE:
                self._fail()
                return
            line = bytes(self._buffer[:index]).rstrip(b'\r')
            del self._buffer[:index + 1]
            if not self._line(line):
                self._fail()
                return
        if len(self._buffer) > self.MAX_LINE:
            self._fail()

    def _line(self, line):
        if not line:
            self._await_blank = False
            return True
        if line.startswith(b':'):
            return not self._await_blank
        if not line.startswith(b'data:') or self._done or self._await_blank:
            return False
        self._await_blank = True
        data = line[5:].lstrip(b' ')
        self._events += 1
        if self._events > self.MAX_EVENTS:
            return False
        if data == b'[DONE]':
            self._done = True
            return True
        try:
            def unique(pairs):
                obj = {}
                for key, value in pairs:
                    if key in obj:
                        raise ValueError('duplicate key')
                    obj[key] = value
                return obj
            obj = json.loads(data, object_pairs_hook=unique,
                             parse_constant=lambda _: (_ for _ in ()).throw(ValueError('constant')))
            if (type(obj) is not dict or 'error' in obj or obj.get('object') != 'chat.completion.chunk'
                    or type(obj.get('choices')) is not list):
                return False
            completion_id = obj.get('id')
            if type(completion_id) is not str or not 1 <= len(completion_id) <= 256:
                return False
            if self._completion_id is None:
                self._completion_id = completion_id
            elif completion_id != self._completion_id:
                return False
            seen = set()
            for choice in obj['choices']:
                if (type(choice) is not dict or type(choice.get('index')) is not int
                        or choice['index'] != 0 or choice['index'] in seen
                        or self._choice_finished or type(choice.get('delta')) is not dict):
                    return False
                seen.add(choice['index'])
                delta = choice['delta']
                if 'content' in delta and delta['content'] is not None:
                    if type(delta['content']) is not str:
                        return False
                    if delta['content']:
                        self._content = True
                if 'tool_calls' in delta:
                    tools = delta['tool_calls']
                    if type(tools) is not list or len(tools) != 1 or type(tools[0]) is not dict:
                        return False
                    tool = tools[0]
                    if type(tool.get('index')) is not int or tool['index'] != 0:
                        return False
                    self._tool = True
                    if 'id' in tool:
                        if self._tool_id or type(tool['id']) is not str or not 1 <= len(tool['id']) <= 128:
                            return False
                        self._tool_id = True
                    if 'type' in tool:
                        if self._tool_type or tool['type'] != 'function':
                            return False
                        self._tool_type = True
                    if 'function' in tool:
                        function = tool['function']
                        if type(function) is not dict or set(function) - {'name', 'arguments'}:
                            return False
                        if 'name' in function:
                            name = function['name']
                            if self._tool_name or type(name) is not str or not 1 <= len(name) <= 128:
                                return False
                            self._tool_name = True
                        if 'arguments' in function:
                            arguments = function['arguments']
                            if type(arguments) is not str:
                                return False
                            self._arguments_seen = True
                            self._arguments += arguments
                            if len(self._arguments.encode('utf-8')) > self.MAX_ARGUMENT_BYTES:
                                return False
                finish = choice.get('finish_reason')
                if finish is not None:
                    if finish == 'stop' and not self._tool and self._content:
                        self._model_output = True
                    elif finish == 'tool_calls' and self._tool and self._tool_id and self._tool_type and self._tool_name and self._arguments_seen:
                        arguments = json.loads(self._arguments, object_pairs_hook=unique,
                            parse_constant=lambda _: (_ for _ in ()).throw(ValueError('constant')))
                        if type(arguments) is not dict:
                            return False
                        self._arguments = ''
                        self._model_output = True
                    else:
                        return False
                    self._choice_finished = True
            return True
        except (ValueError, UnicodeError, RecursionError):
            return False

    def eof(self):
        if self._finished:
            self._fail()
        self._finished = True
        if self._buffer or not self._done or self._await_blank or not self._choice_finished:
            self._fail()
        self._buffer.clear()
        self._arguments = ''
        self._completion_id = None

    def snapshot(self):
        return {'format': 'openai_chat_sse_single_choice',
                'complete_model_response': bool(self._finished and not self._failed and self._done and self._model_output),
                'diagnostic': {'eof_observed': self._finished, 'parse_failed': self._failed,
                               'done_observed': self._done, 'choice_finished': self._choice_finished,
                               'model_output_observed': self._model_output,
                               'bytes_observed': self._bytes, 'events_observed': self._events}}
