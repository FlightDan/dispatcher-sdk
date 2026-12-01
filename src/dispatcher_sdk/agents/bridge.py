"""Minimal MCP stdio bridge to the invocation-scoped SDK capability server."""
import json
import math
import os
import sys
import time
from urllib.request import ProxyHandler, Request, build_opener, urlopen

_STDLIB_URLOPEN = urlopen
_LOOPBACK_OPENER = build_opener(ProxyHandler({}))


def _open_local_url(req, *, timeout):
    if urlopen is _STDLIB_URLOPEN:
        return _LOOPBACK_OPENER.open(req, timeout=timeout)
    return urlopen(req, timeout=timeout)


def _forward(path, payload=None):
    endpoint = os.environ['DISPATCHER_TOOL_ENDPOINT'].rstrip('/')
    token = os.environ['DISPATCHER_TOOL_TOKEN']
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(endpoint + path, data=data, headers={
        'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json',
    }, method='GET' if data is None else 'POST')
    deadline = os.environ.get('DISPATCHER_TOOL_DEADLINE')
    timeout = 30 if deadline is None else float(deadline) - time.time()
    if not math.isfinite(timeout) or timeout <= 0:
        raise TimeoutError('SDK tool deadline ended')
    with _open_local_url(req, timeout=timeout) as response:
        return json.load(response)


def _handle(message):
    method = message.get('method')
    if method == 'initialize':
        return {'protocolVersion': message.get('params', {}).get('protocolVersion', '2024-11-05'),
                'capabilities': {'tools': {}}, 'serverInfo': {'name': 'dispatcher-sdk', 'version': '0.8'}}
    if method == 'ping':
        return {}
    if method == 'tools/list':
        result = _forward('/tools')
        return result if isinstance(result, dict) else {'tools': result}
    if method == 'tools/call':
        params = message.get('params', {})
        result = _forward('/call', {'name': params['name'], 'arguments': params.get('arguments', {})})
        if isinstance(result, dict) and 'content' in result:
            return result
        return {'content': [{'type': 'text', 'text': json.dumps(result, ensure_ascii=False)}]}
    raise ValueError('unsupported method')


def main():
    for line in sys.stdin:
        try:
            message = json.loads(line)
            if 'id' not in message:
                continue
            try:
                response = {'jsonrpc': '2.0', 'id': message['id'], 'result': _handle(message)}
            except Exception:
                response = {'jsonrpc': '2.0', 'id': message['id'],
                            'error': {'code': -32603, 'message': 'SDK tool bridge request failed'}}
            print(json.dumps(response, ensure_ascii=False), flush=True)
        except (ValueError, TypeError):
            continue


if __name__ == '__main__':
    main()
