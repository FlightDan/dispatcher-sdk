"""Linux-specific root admission must not follow a different file backend."""
from pathlib import Path
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.files import FileTools, validate_shared_roots
from dispatcher_sdk.agents.workspace_ownership import WorkspaceOwnership


class FileBackendCapabilityTests(unittest.TestCase):
    def test_linux_root_admission_is_independent_of_file_backend_capability(self):
        with patch.object(FileTools, '_supported', return_value=True), patch.object(
            FileTools, '_linux_openat2_supported', return_value=False
        ):
            with self.assertRaisesRegex(NotImplementedError, 'Linux openat2'):
                WorkspaceOwnership(workspace_roots=[], registry='unused', state_dir='unused')
            with self.assertRaisesRegex(NotImplementedError, 'shared roots'):
                validate_shared_roots([Path('unused')], Path('unused'))
