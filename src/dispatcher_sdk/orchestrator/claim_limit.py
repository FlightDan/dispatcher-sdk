"""Decode the claim limit recorded with a managed legacy adoption."""


def claim_control_value(connection, row):
    value = dict(row)
    # Orchestrator schema 6 keeps a non-null numeric placeholder. Only
    # an explicit null in the matching adoption manifest means unlimited.
    if value["max_claims"] == 0 and connection.execute(
            "SELECT 1 FROM sdk_legacy_adoptions WHERE run_id=? "
            "AND json_type(immutable_evidence,'$.max_claims')='null'",
            (value["run_id"],)).fetchone() is not None:
        value["max_claims"] = None
    return value
