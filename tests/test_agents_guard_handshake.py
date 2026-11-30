"""Real loopback handshake tests; these do not exercise Windows Jobs."""
import json
import socket
import threading
import time
import unittest

from dispatcher_sdk.agents.opencode import (
    OpenCodeCancelledError, OpenCodeError, OpenCodeTimeoutError,
    _guard_ready, _windows_guard_connection,
)


class GuardHandshakeTests(unittest.TestCase):
    def listener(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        self.addCleanup(listener.close)
        return listener

    def test_segmented_hello_and_following_protocol(self):
        listener = self.listener()
        token = 'private-correct-token'
        sent = threading.Event()
        proceed = threading.Event()
        failures = []
        def peer():
            try:
                with socket.create_connection(listener.getsockname(), timeout=2) as sock:
                    sock.sendall(b'{"hello_')
                    sock.sendall(b'token":"private-correct-token"}\n')
                    sent.set()
                    if proceed.wait(2):
                        sock.sendall(b'next-frame\n')
            except OSError as exc:
                failures.append(type(exc).__name__)
        worker = threading.Thread(target=peer)
        worker.start()
        try:
            control = _windows_guard_connection(listener, token, time.time() + 2, lambda: False)
            with control:
                self.assertTrue(sent.wait(1))
                self.assertFalse(control.get_inheritable())
                proceed.set()
                control.settimeout(2)
                self.assertEqual(control.recv(128), b'next-frame\n')
        finally:
            proceed.set()
            worker.join(3)
        self.assertFalse(worker.is_alive())
        self.assertEqual(failures, [])

    def test_wrong_extra_and_non_ascii_are_rejected_without_token(self):
        token = 'private-expected-token'
        payloads = [json.dumps({'hello_token': 'wrong-private-token'}).encode() + b'\n',
                    json.dumps({'hello_token': token, 'extra': 1}).encode() + b'\n',
                    json.dumps({'hello_token': token}).encode() + b'\nextra',
                    json.dumps({'hello_token': 'private-\u00e9'}, ensure_ascii=False).encode() + b'\n']
        for payload in payloads:
            with self.subTest(payload_type=payloads.index(payload)):
                listener = self.listener()
                with socket.create_connection(listener.getsockname(), timeout=2) as peer:
                    peer.sendall(payload)
                    with self.assertRaises(OpenCodeError) as caught:
                        _windows_guard_connection(listener, token, time.time() + 2, lambda: False)
                    self.assertNotIn(token, str(caught.exception))
                    self.assertNotIn('wrong-private-token', str(caught.exception))
                    self.assertNotIn('private-\u00e9', str(caught.exception))

    def test_cancellation_interrupts_silent_peer(self):
        listener = self.listener()
        with socket.create_connection(listener.getsockname(), timeout=2):
            cancelled = threading.Event()
            timer = threading.Timer(.15, cancelled.set)
            timer.start()
            started = time.monotonic()
            try:
                with self.assertRaises(OpenCodeCancelledError):
                    _windows_guard_connection(listener, 'token', time.time() + 2, cancelled.is_set)
            finally:
                timer.cancel()
                timer.join()
            self.assertLess(time.monotonic() - started, 1.2)

    def test_drip_does_not_reset_original_deadline(self):
        listener = self.listener()
        peer = socket.create_connection(listener.getsockname(), timeout=2)
        stop = threading.Event()
        def drip():
            while not stop.wait(.035):
                try:
                    peer.sendall(b' ')
                except OSError:
                    break
        worker = threading.Thread(target=drip)
        worker.start()
        watchdog = threading.Timer(1.3, peer.close)
        watchdog.start()
        try:
            start = time.monotonic()
            with self.assertRaises(OpenCodeTimeoutError):
                _windows_guard_connection(listener, 'token', time.time() + .3, lambda: False)
            self.assertLess(time.monotonic() - start, 1.2)
        finally:
            stop.set()
            watchdog.cancel()
            watchdog.join()
            peer.close()
            worker.join(2)
        self.assertFalse(worker.is_alive())

    def test_ready_partial_and_exact_single_operation(self):
        host, guard = socket.socketpair()
        self.addCleanup(host.close)
        self.addCleanup(guard.close)
        received = []
        def serve():
            guard.settimeout(2)
            data = bytearray()
            while b'\n' not in data:
                data.extend(guard.recv(4096))
            received.append(bytes(data))
            guard.sendall(b'{"rea')
            guard.sendall(b'dy":true}\n')
        worker = threading.Thread(target=serve)
        worker.start()
        try:
            _guard_ready(host, {'operation_id': 'once', 'attempt': 2}, time.time() + 2, lambda: False)
            worker.join(2)
            self.assertFalse(worker.is_alive())
            self.assertEqual(received, [b'{"operation_id":"once","attempt":2}\n'])
            guard.settimeout(.1)
            with self.assertRaises(socket.timeout):
                guard.recv(1)
        finally:
            host.close()
            guard.close()
            worker.join(2)

    def test_ready_cancel_after_operation_received(self):
        host, guard = socket.socketpair()
        self.addCleanup(host.close)
        self.addCleanup(guard.close)
        received = threading.Event()
        cancelled = threading.Event()
        def serve():
            guard.settimeout(2)
            guard.recv(4096)
            received.set()
            cancelled.set()
        worker = threading.Thread(target=serve)
        worker.start()
        try:
            with self.assertRaises(OpenCodeCancelledError):
                _guard_ready(host, {'operation_id': 'cancel'}, time.time() + 2, cancelled.is_set)
            self.assertTrue(received.is_set())
        finally:
            host.close()
            guard.close()
            worker.join(2)
        self.assertFalse(worker.is_alive())

    def test_ready_drip_uses_original_deadline(self):
        host, guard = socket.socketpair()
        stop = threading.Event()
        def serve():
            try:
                guard.settimeout(2)
                guard.recv(4096)
                while not stop.wait(.035):
                    guard.sendall(b' ')
            except OSError:
                pass
        worker = threading.Thread(target=serve)
        worker.start()
        watchdog = threading.Timer(1.2, guard.close)
        watchdog.start()
        try:
            started = time.monotonic()
            with self.assertRaises(OpenCodeTimeoutError):
                _guard_ready(host, {'operation_id': 'drip'}, time.time() + .3, lambda: False)
            self.assertLess(time.monotonic() - started, 1.1)
        finally:
            stop.set()
            watchdog.cancel()
            watchdog.join()
            host.close()
            guard.close()
            worker.join(2)
        self.assertFalse(worker.is_alive())

    def test_ready_closed_or_invalid_rejected(self):
        for payload in (None, b'not-json\n', b'{"ready":true,"extra":1}\n',
                        b'{"ready":true}\nextra', b'{"ready":1}\n'):
            with self.subTest(payload=payload):
                host, guard = socket.socketpair()
                def serve():
                    try:
                        guard.settimeout(2)
                        guard.recv(4096)
                        if payload is not None:
                            guard.sendall(payload)
                    finally:
                        guard.close()
                worker = threading.Thread(target=serve)
                worker.start()
                try:
                    with self.assertRaises(OpenCodeError):
                        _guard_ready(host, {'operation_id': 'bad'}, time.time() + 2, lambda: False)
                finally:
                    host.close()
                    worker.join(2)
                self.assertFalse(worker.is_alive())

    def test_oversize_operation_rejected_before_write(self):
        host, guard = socket.socketpair()
        with host, guard:
            with self.assertRaises(OpenCodeError):
                _guard_ready(host, {'operation_id': 'x' * 32768}, time.time() + 2, lambda: False)
            guard.settimeout(.1)
            with self.assertRaises(socket.timeout):
                guard.recv(1)


if __name__ == '__main__':
    unittest.main()
