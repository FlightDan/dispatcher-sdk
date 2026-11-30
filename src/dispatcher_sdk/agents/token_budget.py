"""Host-attested request bounds and bounded, conservative provider usage facts."""
import json

_MAX_USAGE_BYTES = 1024 * 1024
_MAX_EVENTS = 1_048_576


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key')
        result[key] = value
    return result


def _decode(raw):
    return json.loads(raw, object_pairs_hook=_object)


def _count(value):
    if type(value) is not int or not 0 <= value <= 2**53:
        raise ValueError('invalid token count')
    return value


def validate_policy(policy):
    if type(policy) is not dict or set(policy) != {'request_limit', 'output_limit'}:
        raise ValueError('token policy requires request_limit and output_limit')
    request, output = (_count(policy[key]) for key in ('request_limit', 'output_limit'))
    if not 0 < output <= request:
        raise ValueError('invalid token policy bounds')
    return dict(policy)


def prepare_request(body, *, model, provider, policy, path):
    """Restrict the exact model/output; host attests the total billable bound."""
    policy = validate_policy(policy)
    value = _decode(body)
    if type(value) is not dict or value.get('model') != model:
        raise ValueError('token-metered request model differs from host policy')
    stream = value.get('stream', False)
    if type(stream) is not bool:
        raise ValueError('invalid streaming flag')
    if provider == 'openai-compatible':
        if value.get('n', 1) != 1 or type(value.get('n', 1)) is not int:
            raise ValueError('token metering requires a single completion')
        if path != '/chat/completions':
            raise ValueError('token metering requires chat completions')
        key = 'max_completion_tokens' if 'max_completion_tokens' in value else 'max_tokens'
        if key == 'max_completion_tokens':
            value.pop('max_tokens', None)
        if stream:
            options = value.get('stream_options', {})
            if type(options) is not dict:
                raise ValueError('invalid stream options')
            value['stream_options'] = {**options, 'include_usage': True}
    elif provider == 'anthropic':
        key = 'max_tokens'
    else:
        raise ValueError('unsupported token provider')
    requested = value.get(key, policy['output_limit'])
    if _count(requested) == 0:
        raise ValueError('output token limit must be positive')
    value[key] = min(requested, policy['output_limit'])
    return json.dumps(value, ensure_ascii=True, separators=(',', ':')).encode(), stream


def _openai_usage(value):
    if type(value) is not dict:
        raise ValueError('missing provider usage')
    total = _count(value['prompt_tokens']) + _count(value['completion_tokens'])
    if 'total_tokens' in value and _count(value['total_tokens']) != total:
        raise ValueError('conflicting provider usage')
    return total


def _anthropic_input(value):
    return sum(_count(value.get(key, 0)) for key in
               ('input_tokens', 'cache_creation_input_tokens', 'cache_read_input_tokens'))


class UsageFact:
    """Observe bounded bytes; only a complete successful response can settle."""
    def __init__(self, provider, streaming, limit):
        self.provider, self.streaming, self.limit = provider, streaming, limit
        self._body = bytearray()
        self._carry = b''
        self._overflow = False
        self._invalid = False
        self._ended_with_delimiter = False
        self._event_count = 0
        self._terminal = False
        self._total = None
        self._start = None
        self._output = None
        self._inputs = None
        self._initial_output = None
        self._completion_finished = False
        self._completion_id = None

    def feed(self, chunk):
        if self._overflow or self._invalid or not chunk:
            return
        if not self.streaming:
            if len(self._body) + len(chunk) > _MAX_USAGE_BYTES:
                self._overflow = True
                self._body.clear()
            else:
                self._body.extend(chunk)
            return
        raw = self._carry + bytes(chunk)
        if raw.endswith(b'\r'):
            self._carry = b'\r'
            raw = raw[:-1]
        else:
            self._carry = b''
        if raw:
            self._body.extend(raw.replace(b'\r\n', b'\n').replace(b'\r', b'\n'))
        self._drain_stream_frames()

    def _drain_stream_frames(self):
        offset = 0
        while True:
            sep = self._body.find(b'\n\n', offset)
            if sep < 0:
                break
            frame_len = sep - offset
            if frame_len > _MAX_USAGE_BYTES:
                self._overflow = True
                self._body.clear()
                return
            frame_bytes = bytes(self._body[offset:sep])
            offset = sep + 2
            self._ended_with_delimiter = True
            try:
                self._consume_stream_event(frame_bytes.decode('utf-8'))
            except (ValueError, TypeError, KeyError, UnicodeError, RecursionError):
                self._invalid = True
                self._body.clear()
                return
        if offset:
            del self._body[:offset]
        if len(self._body) > 0:
            self._ended_with_delimiter = False
            if len(self._body) > _MAX_USAGE_BYTES:
                self._overflow = True
                self._body.clear()

    def finish(self):
        if self._overflow or self._invalid:
            return None
        try:
            if not self.streaming:
                value = _decode(self._body)
                if type(value) is not dict:
                    raise ValueError('invalid provider document')
                if value.get('error') is not None:
                    raise ValueError('provider error document')
                if self.provider == 'openai-compatible':
                    if value.get('object') != 'chat.completion' or type(value.get('choices')) is not list or not value['choices']:
                        raise ValueError('unsupported completion document')
                    total = _openai_usage(value['usage'])
                else:
                    if value.get('type') != 'message' or value.get('role') != 'assistant' or type(value.get('content')) is not list:
                        raise ValueError('unsupported message document')
                    usage = value['usage']
                    _count(usage['input_tokens'])
                    total = _anthropic_input(usage) + _count(usage['output_tokens'])
            else:
                total = self._stream_usage()
            return total if total <= self.limit else None
        except (ValueError, TypeError, KeyError, UnicodeError, RecursionError):
            return None

    def _consume_stream_event(self, event):
        self._event_count += 1
        if self._event_count > _MAX_EVENTS:
            raise ValueError('event count exceeded')
        data = '\n'.join(line[5:].lstrip(' ') for line in event.split('\n') if line.startswith('data:'))
        if not data:
            return
        if self._terminal:
            raise ValueError('data after terminal event')
        if self.provider == 'openai-compatible' and data == '[DONE]':
            self._terminal = True
            return
        value = _decode(data)
        if type(value) is not dict:
            raise ValueError('invalid provider event')
        if self.provider == 'openai-compatible':
            if value.get('error') is not None:
                raise ValueError('provider stream error')
            if value.get('object') != 'chat.completion.chunk':
                raise ValueError('unsupported completion chunk')
            identity = value.get('id')
            if type(identity) is not str or not identity:
                raise ValueError('missing completion identity')
            if self._completion_id is not None and identity != self._completion_id:
                raise ValueError('conflicting completion identity')
            self._completion_id = identity
            choices = value.get('choices')
            if type(choices) is not list or len(choices) > 1:
                raise ValueError('invalid completion choices')
            if choices:
                choice = choices[0]
                if (self._completion_finished or type(choice) is not dict
                        or type(choice.get('index')) is not int or choice['index'] != 0
                        or type(choice.get('delta')) is not dict):
                    raise ValueError('invalid completion choice')
                reason = choice.get('finish_reason')
                if reason is not None:
                    if reason not in ('stop', 'length', 'tool_calls', 'content_filter', 'function_call'):
                        raise ValueError('unsupported completion finish')
                    self._completion_finished = True
            if value.get('usage') is not None:
                if self._total is not None or not self._completion_finished:
                    raise ValueError('duplicate usage')
                self._total = _openai_usage(value['usage'])
            elif not choices:
                raise ValueError('empty completion event')
        else:
            kind = value['type']
            if kind == 'error':
                raise ValueError('provider stream error')
            if kind == 'message_start':
                if self._start is not None:
                    raise ValueError('duplicate start')
                usage = value['message']['usage']
                _count(usage['input_tokens'])
                self._inputs = {key: _count(usage.get(key, 0)) for key in
                                ('input_tokens', 'cache_creation_input_tokens', 'cache_read_input_tokens')}
                self._start = sum(self._inputs.values())
                self._initial_output = _count(usage['output_tokens'])
            elif kind == 'message_delta':
                if self._start is None:
                    raise ValueError('usage delta before start')
                usage = value['usage']
                next_output = _count(usage['output_tokens'])
                if next_output < (self._initial_output if self._output is None else self._output):
                    raise ValueError('decreasing cumulative output')
                self._output = next_output
                for key in self._inputs:
                    if key in usage:
                        current = _count(usage[key])
                        if current < self._inputs[key]:
                            raise ValueError('decreasing cumulative input')
                        self._inputs[key] = current
                self._start = sum(self._inputs.values())
            elif kind == 'message_stop':
                self._terminal = True

    def _stream_usage(self):
        if self._carry:
            self._body.extend(b'\n')
            self._carry = b''
            self._drain_stream_frames()
        if self._overflow or self._invalid:
            raise ValueError('invalid event stream')
        # A partial final event cannot supply an authoritative terminal fact.
        if self._body or not self._ended_with_delimiter:
            raise ValueError('truncated event stream')
        total = self._total
        if self.provider == 'anthropic' and self._start is not None and self._output is not None:
            total = self._start + self._output
        if not self._terminal or total is None:
            raise ValueError('missing final usage')
        if self.provider == 'openai-compatible' and not self._completion_finished:
            raise ValueError('missing finished completion')
        return total
