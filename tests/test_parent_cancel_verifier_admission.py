"""Only a proven pre-read control-lock refusal permits another read attempt."""
import unittest

from dispatcher_sdk.execution_kernel.errors import _ControlAdmissionTimeout
from scripts.verify_agent_parent_cancel_native import is_control_lock_admission_timeout


class ParentCancelAdmissionTests(unittest.TestCase):
    def test_current_sdk_lock_refusal_and_original_marker_are_recognized(self):
        for error_type in (TimeoutError, _ControlAdmissionTimeout):
            with self.subTest(error_type=error_type.__name__):
                self.assertTrue(is_control_lock_admission_timeout(
                    error_type('Kernel control lock admission timed out')))

    def test_body_deadline_budget_and_unrelated_failures_are_not_retryable(self):
        class ForeignTimeout(TimeoutError):
            pass
        for error in (
            TimeoutError('Kernel transaction control deadline elapsed'),
            _ControlAdmissionTimeout('Kernel control admission budget elapsed'),
            ForeignTimeout('Kernel control lock admission timed out'),
            RuntimeError('Kernel control lock admission timed out'),
            ValueError('invalid lease identity'),
        ):
            with self.subTest(error_type=type(error).__name__, message=str(error)):
                self.assertFalse(is_control_lock_admission_timeout(error))


if __name__ == '__main__':
    unittest.main()
