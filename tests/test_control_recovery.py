import pytest
from dispatcher_sdk import WorkflowEngine


def test_recovery_preserves_new_wait_and_superseding_revision(tmp_path):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        store = engine.store
        store.create_or_get_run("r", "wf", None)
        store.update_run_status("r", "failed")
        rev = store.get_run("r")["revision"]
        store.open_wait("r", "approval")
        recover = lambda: engine.recover_failed_run("r", reason="retry", expected_epoch=0, expected_revision=rev)
        assert recover()["status"] == "blocked"
        assert store.get_wait("r", "approval")["state"] == "open"
        engine.reopen_run("r")
        assert recover()["status"] == "blocked"
        assert store.get_reopen_epoch("r") == 1
    finally:
        engine.close()


def test_reopen_notification_follows_outer_commit_and_skips_rollback(tmp_path, monkeypatch):
    engine = WorkflowEngine(tmp_path, enable_dbos=False)
    try:
        store = engine.store
        store.create_or_get_run("r", "wf", None)
        observed = []
        monkeypatch.setattr("dispatcher_sdk.workflows._run_lease.signal_superseded_drivers",
                            lambda *args: observed.append(store.get_reopen_epoch("r")))
        with pytest.raises(ValueError):
            with store.run_transaction("r", control=True):
                engine.reopen_run("r")
                assert not observed
                raise ValueError("abort")
        assert not observed and store.get_reopen_epoch("r") == 0
        with store.run_transaction("r", control=True):
            engine.reopen_run("r")
            assert not observed
        assert observed == [1]
    finally:
        engine.close()
