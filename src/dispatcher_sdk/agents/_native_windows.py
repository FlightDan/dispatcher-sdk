"""Native Windows Job containment for a trusted arbitrary server executable.

This is containment, not a sandbox against hostile same-user processes.
"""
from __future__ import annotations

import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import shutil
import subprocess
import time

from ..execution_kernel._windows_runtime import (
    _WinAPI, _ExtendedLimits, _StartupInfoEx, _ProcessInformation,
    _JOB_LIST_ATTRIBUTE, _KILL_ON_JOB_CLOSE, _CREATE_SUSPENDED,
    _EXTENDED_STARTUPINFO_PRESENT, _CREATE_NO_WINDOW,
)

_HANDLE_LIST_ATTRIBUTE = 0x00020002
_STARTF_USESTDHANDLES = 0x00000100
_DUPLICATE_SAME_ACCESS = 0x00000002


class NativeJob:
    """Own the only non-inheritable Job handle and a suspended child."""
    def __init__(self, argv):
        if os.name != 'nt':
            raise RuntimeError('native Windows required')
        if not argv or any(type(arg) is not str or not arg for arg in argv):
            raise ValueError('server argv must contain nonempty strings')
        if Path(argv[0]).suffix.lower() in ('.cmd', '.bat'):
            comspec = os.environ.get('COMSPEC') or shutil.which('cmd.exe')
            if not comspec:
                raise FileNotFoundError('Windows cmd.exe not found')
            argv = [str(Path(comspec).resolve()), '/d', '/s', '/c', *argv]
        import msvcrt
        api = self.api = _WinAPI()
        dll = api.dll
        self.job = None
        self.process = _ProcessInformation()
        attributes = None
        initialized = False
        handles = []
        process_possibly_created = False
        try:
            self.job = dll.CreateJobObjectW(None, None)
            api.check(self.job, 'CreateJobObjectW')
            limits = _ExtendedLimits()
            limits.BasicLimitInformation.LimitFlags = _KILL_ON_JOB_CLOSE
            api.check(dll.SetInformationJobObject(self.job, 9, ctypes.byref(limits), ctypes.sizeof(limits)),
                      'SetInformationJobObject')
            # Duplicates alone are inheritable and are named explicitly in the
            # handle list. The control pipe/socket and Job never enter it.
            current = dll.GetCurrentProcess()
            with open(os.devnull, 'rb') as null:
                for fd in (null.fileno(), 1, 2):
                    source = wintypes.HANDLE(msvcrt.get_osfhandle(fd))
                    duplicate = wintypes.HANDLE()
                    api.check(dll.DuplicateHandle(current, source, current, ctypes.byref(duplicate), 0, True,
                                                  _DUPLICATE_SAME_ACCESS), 'DuplicateHandle')
                    handles.append(duplicate)
                size = ctypes.c_size_t()
                dll.InitializeProcThreadAttributeList(None, 2, 0, ctypes.byref(size))
                if not size.value:
                    api.check(False, 'InitializeProcThreadAttributeList(size)')
                attributes = ctypes.create_string_buffer(size.value)
                api.check(dll.InitializeProcThreadAttributeList(attributes, 2, 0, ctypes.byref(size)),
                          'InitializeProcThreadAttributeList')
                initialized = True
                jobs = (wintypes.HANDLE * 1)(self.job)
                inherited = (wintypes.HANDLE * len(handles))(*(item.value for item in handles))
                api.check(dll.UpdateProcThreadAttribute(attributes, 0, _JOB_LIST_ATTRIBUTE,
                          ctypes.byref(jobs), ctypes.sizeof(jobs), None, None), 'JOB_LIST')
                api.check(dll.UpdateProcThreadAttribute(attributes, 0, _HANDLE_LIST_ATTRIBUTE,
                          ctypes.byref(inherited), ctypes.sizeof(inherited), None, None), 'HANDLE_LIST')
                startup = _StartupInfoEx()
                startup.StartupInfo.cb = ctypes.sizeof(startup)
                startup.StartupInfo.dwFlags = _STARTF_USESTDHANDLES
                startup.StartupInfo.hStdInput, startup.StartupInfo.hStdOutput, startup.StartupInfo.hStdError = handles
                startup.lpAttributeList = ctypes.cast(attributes, ctypes.c_void_p)
                if Path(argv[0]).name.lower() in ('cmd.exe', 'cmd') and argv[1:4] == ['/d', '/s', '/c']:
                    inner = subprocess.list2cmdline(argv[4:])
                    cmdline = f'"{argv[0]}" /d /s /c "{inner}"'
                else:
                    cmdline = subprocess.list2cmdline(argv)
                command = ctypes.create_unicode_buffer(cmdline)
                process_possibly_created = True
                created = dll.CreateProcessW(argv[0], command, None, None, True,
                    _CREATE_SUSPENDED | _EXTENDED_STARTUPINFO_PRESENT | _CREATE_NO_WINDOW,
                    None, None, ctypes.byref(startup), ctypes.byref(self.process))
                if not created:
                    process_possibly_created = False
                api.check(created, 'CreateProcessW')
            assigned = wintypes.BOOL()
            api.check(dll.IsProcessInJob(self.process.hProcess, self.job, ctypes.byref(assigned)), 'IsProcessInJob')
            if not assigned.value:
                raise RuntimeError('native server was not assigned to its Job')
        except BaseException as exc:
            try:
                if not process_possibly_created:
                    setattr(exc, '_native_precreation_failure', True)
            except BaseException:
                pass
            self.close()
            raise
        finally:
            if initialized:
                dll.DeleteProcThreadAttributeList(attributes)
            for handle in handles:
                dll.CloseHandle(handle)

    def resume(self):
        result = self.api.dll.ResumeThread(self.process.hThread)
        if result == 0xFFFFFFFF:
            self.api.check(False, 'ResumeThread')
        if result != 1:
            raise RuntimeError('unexpected native server suspend count')

    def running(self):
        result = self.api.dll.WaitForSingleObject(self.process.hProcess, 0)
        if result == 258:
            return True
        if result == 0:
            return False
        self.api.check(False, 'WaitForSingleObject')

    def cleanup(self, deadline):
        if not self.job:
            return False
        self.api.check(self.api.dll.TerminateJobObject(self.job, 1), 'TerminateJobObject')
        while True:
            if self.api.active(self.job) == 0:
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(min(.01, max(0, deadline - time.monotonic())))

    def close(self):
        for handle in (self.process.hThread, self.process.hProcess, self.job):
            if handle:
                self.api.dll.CloseHandle(handle)
        self.process = _ProcessInformation()
        self.job = None
