"""Inject the real owner admission boundary as well as legacy thread starts."""
from contextlib import ExitStack, contextmanager
import threading
from unittest.mock import patch

from dispatcher_sdk.execution_kernel._host_launcher import HostOwner

_start_thread = threading.Thread.start
_begin_owner = HostOwner.begin


def start_host_owner_or_thread(owner):
    if isinstance(owner, HostOwner):
        return _begin_owner(owner)
    return _start_thread(owner)


@contextmanager
def patch_host_start(*args, **kwargs):
    with ExitStack() as stack:
        result = stack.enter_context(patch.object(threading.Thread, 'start', *args, **kwargs))
        stack.enter_context(patch.object(HostOwner, 'begin', *args, **kwargs))
        yield result
