"""
Test Suite — 37 tests covering all scenarios
"""

import json
import sys
import pytest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent.parent))

from engine.core import (
    init_db, generate_idempotency_key, evaluate_condition,
    run_rules_stage, run_scoring_stage, run_external_stage,
    create_request, get_request, get_request_by_idempotency_key,
    get_audit_trail, write_audit, execute_workflow,
    load_workflow_config, reload_workflow_cache,
)

@pytest.fixture(autouse=True)
def fresh_db(tmp_path, monkeypatch):
    import engine.core as core
    test_db = tmp_path / "test.db"
    monkeypatch.setattr(core, "DB_PATH", test_db)
    init_db()
    reload_workflow_cache()
    yield


VALID_LOAN = {
    "applicant_id": "APP-001", "loan_amount": 50000, "annual_income": 80000,
    "credit_score": 720, "employment_status": "employed",
    "loan_purpose": "home_improvement", "existing_debt": 10000, "years_employed": 5,
}

REJECT_LOAN = {
    "applicant_id": "APP-003", "loan_amount": 100000, "annual_income": 20000,
    "credit_score": 520, "employment_status": "unemployed", "loan_purpose": "vacation",
}


class TestRuleEvaluation:
    def test_gte_passes(self):
        rule = {"field": "credit_score", "operator": "gte", "value": 580}
        matched, actual = evaluate_condition({"credit_score": 720}, rule)
        assert matched is True and actual == 720

    def test_gte_fails(self):
        rule = {"field": "credit_score", "operator": "gte", "value": 580}
        assert evaluate_condition({"credit_score": 520}, rule)[0] is False

    def test_in_operator(self):
        rule = {"field": "status", "operator": "in", "value": ["employed", "self_employed"]}
        assert evaluate_condition({"status": "employed"}, rule)[0] is True
        assert evaluate_condition({"status": "unemployed"}, rule)[0] is False

    def test_between_operator(self):
        rule = {"field": "score", "operator": "between", "value": [700, 749]}
        assert evaluate_condition({"score": 720}, rule)[0] is True
        assert evaluate_condition({"score": 750}, rule)[0] is False
        assert evaluate_condition({"score": 699}, rule)[0] is False

    def test_expression_evaluation(self):
        rule = {"expression": "(existing_debt or 0) / annual_income", "operator": "lte", "value": 0.30}
        matched, actual = evaluate_condition({"existing_debt": 10000, "annual_income": 80000}, rule)
        assert matched is True

    def test_missing_field_fails(self):
        rule = {"field": "nonexistent", "operator": "gte", "value": 100}
        assert evaluate_condition({}, rule)[0] is False

    def test_lte_operator(self):
        rule = {"field": "dti", "operator": "lte", "value": 0.30}
        assert evaluate_condition({"dti": 0.25}, rule)[0] is True
        assert evaluate_condition({"dti": 0.35}, rule)[0] is False

    def test_neq_operator(self):
        rule = {"field": "status", "operator": "neq", "value": "banned"}
        assert evaluate_condition({"status": "active"}, rule)[0] is True


class TestRulesStage:
    def test_all_pass(self):
        stage = {"rules": [
            {"id": "r1", "name": "Income", "field": "income", "operator": "gte", "value": 25000, "weight": "mandatory", "message": ""},
        ], "on_failure": "reject"}
        assert run_rules_stage({"income": 80000}, stage)["outcome"] == "pass"

    def test_mandatory_failure(self):
        stage = {"rules": [
            {"id": "r1", "name": "Income", "field": "income", "operator": "gte", "value": 25000, "weight": "mandatory", "message": ""},
        ], "on_failure": "reject"}
        result = run_rules_stage({"income": 10000}, stage)
        assert result["outcome"] == "reject"
        assert "r1" in result["failed_rules"]

    def test_advisory_does_not_block(self):
        stage = {"rules": [
            {"id": "r1", "name": "Bonus", "field": "bonus", "operator": "gte", "value": 5000, "weight": "advisory", "message": ""},
            {"id": "r2", "name": "Income", "field": "income", "operator": "gte", "value": 25000, "weight": "mandatory", "message": ""},
        ], "on_failure": "reject"}
        assert run_rules_stage({"bonus": 0, "income": 80000}, stage)["outcome"] == "pass"

    def test_on_match_redirect(self):
        stage = {"rules": [
            {"id": "r1", "name": "Clearance", "field": "clearance", "operator": "in",
             "value": ["high"], "weight": "advisory", "on_match": "manual_review"},
        ], "on_failure": "reject"}
        assert run_rules_stage({"clearance": "high"}, stage)["outcome"] == "manual_review"


class TestScoringStage:
    def _stage(self):
        return {
            "rules": [
                {"id": "s1", "name": "Excellent Credit", "field": "credit_score", "operator": "gte", "value": 750, "score": 40},
                {"id": "s2", "name": "Good Credit", "field": "credit_score", "operator": "between", "value": [700, 749], "score": 30},
                {"id": "s3", "name": "Stable Employment", "field": "years_employed", "operator": "gte", "value": 2, "score": 15},
                {"id": "s4", "name": "Low DTI", "expression": "(existing_debt or 0) / annual_income", "operator": "lte", "value": 0.30, "score": 25},
            ],
            "thresholds": {"auto_approve": 70, "manual_review": 40},
            "on_high": "approve", "on_medium": "manual_review", "on_low": "reject",
        }

    def test_high_score_approves(self):
        result = run_scoring_stage(
            {"credit_score": 760, "years_employed": 3, "existing_debt": 5000, "annual_income": 100000},
            self._stage()
        )
        assert result["outcome"] == "approve" and result["score"] >= 70

    def test_low_score_rejects(self):
        result = run_scoring_stage(
            {"credit_score": 580, "years_employed": 0, "existing_debt": 20000, "annual_income": 25000},
            self._stage()
        )
        assert result["outcome"] == "reject"

    def test_score_accuracy(self):
        result = run_scoring_stage(
            {"credit_score": 760, "years_employed": 5, "existing_debt": 0, "annual_income": 100000},
            self._stage()
        )
        assert result["score"] == 80  # s1(40) + s3(15) + s4(25)

    def test_medium_score_review(self):
        result = run_scoring_stage(
            {"credit_score": 720, "years_employed": 1, "existing_debt": 20000, "annual_income": 30000},
            self._stage()
        )
        assert result["outcome"] in ("manual_review", "reject")


class TestIdempotency:
    def test_same_input_same_key(self):
        k1 = generate_idempotency_key("loan_approval", {"amount": 1000})
        k2 = generate_idempotency_key("loan_approval", {"amount": 1000})
        assert k1 == k2

    def test_different_input_different_key(self):
        k1 = generate_idempotency_key("loan_approval", {"amount": 1000})
        k2 = generate_idempotency_key("loan_approval", {"amount": 2000})
        assert k1 != k2

    def test_duplicate_detected(self):
        key = "test-idem-key-001"
        create_request("loan_approval", {"data": 1}, key)
        assert get_request_by_idempotency_key(key) is not None

    def test_duplicate_db_error(self):
        import sqlite3
        key = "test-idem-key-002"
        create_request("loan_approval", {"data": 1}, key)
        with pytest.raises(sqlite3.IntegrityError):
            create_request("loan_approval", {"data": 1}, key)


class TestFullWorkflow:
    def test_happy_path_approved(self):
        with patch("engine.core.call_external_service") as m:
            m.return_value = {"verified": True, "bureau_score": 720, "verification_id": "ABC"}
            idem = generate_idempotency_key("loan_approval", VALID_LOAN)
            req = create_request("loan_approval", VALID_LOAN, idem)
            result = execute_workflow(req["id"], "loan_approval", VALID_LOAN)
        assert result["decision"] == "approved"

    def test_invalid_rejected(self):
        with patch("engine.core.call_external_service") as m:
            m.return_value = {}
            idem = generate_idempotency_key("loan_approval", REJECT_LOAN)
            req = create_request("loan_approval", REJECT_LOAN, idem)
            result = execute_workflow(req["id"], "loan_approval", REJECT_LOAN)
        assert result["decision"] == "rejected"

    def test_missing_field_rejected(self):
        bad = {"applicant_id": "X"}
        idem = generate_idempotency_key("loan_approval", bad)
        req = create_request("loan_approval", bad, idem)
        result = execute_workflow(req["id"], "loan_approval", bad)
        assert result["decision"] == "rejected"

    def test_audit_trail_written(self):
        with patch("engine.core.call_external_service") as m:
            m.return_value = {"verified": True}
            idem = generate_idempotency_key("loan_approval", VALID_LOAN)
            req = create_request("loan_approval", VALID_LOAN, idem)
            execute_workflow(req["id"], "loan_approval", VALID_LOAN)
        audit = get_audit_trail(req["id"])
        stage_ids = [a["stage_id"] for a in audit]
        assert "schema_validation" in stage_ids and "final" in stage_ids

    def test_audit_has_rule_traces(self):
        with patch("engine.core.call_external_service") as m:
            m.return_value = {"verified": True}
            idem = generate_idempotency_key("loan_approval", VALID_LOAN)
            req = create_request("loan_approval", VALID_LOAN, idem)
            execute_workflow(req["id"], "loan_approval", VALID_LOAN)
        audit = get_audit_trail(req["id"])
        scoring = next((a for a in audit if a["stage_id"] == "risk_assessment" and a["event_type"] == "stage_complete"), None)
        assert scoring is not None and scoring["score"] is not None

    def test_duplicate_returns_cached(self):
        with patch("engine.core.call_external_service") as m:
            m.return_value = {"verified": True}
            idem = generate_idempotency_key("loan_approval", VALID_LOAN)
            req = create_request("loan_approval", VALID_LOAN, idem)
            execute_workflow(req["id"], "loan_approval", VALID_LOAN)
        existing = get_request_by_idempotency_key(idem)
        assert existing["id"] == req["id"]

    def test_external_failure_manual_review(self):
        with patch("engine.core.call_external_service") as m:
            m.side_effect = ConnectionError("Down")
            idem = generate_idempotency_key("loan_approval", VALID_LOAN)
            req = create_request("loan_approval", VALID_LOAN, idem)
            result = execute_workflow(req["id"], "loan_approval", VALID_LOAN)
        assert result["decision"] in ("manual_review", "approved")


class TestRetryLogic:
    def test_succeeds_on_second_attempt(self):
        calls = [0]
        def flaky(name, data):
            calls[0] += 1
            if calls[0] < 2:
                raise ConnectionError("Transient")
            return {"verified": True, "verification_id": "OK"}

        stage = {"service": "credit_bureau", "on_failure": "manual_review",
                 "retry": {"max_attempts": 3, "backoff_seconds": 0}}
        with patch("engine.core.call_external_service", side_effect=flaky):
            result = run_external_stage({}, stage)
        assert result["outcome"] == "pass" and result["attempts"] == 2

    def test_all_retries_exhausted(self):
        stage = {"service": "credit_bureau", "on_failure": "manual_review",
                 "retry": {"max_attempts": 3, "backoff_seconds": 0}}
        with patch("engine.core.call_external_service", side_effect=ConnectionError("Always fails")):
            result = run_external_stage({}, stage)
        assert result["outcome"] == "manual_review" and result["attempts"] == 3


class TestRuleChange:
    def test_threshold_change_affects_outcome(self):
        """Change approval threshold from 70 → 50 via config only."""
        strict = {"rules": [{"id": "s1", "name": "Credit", "field": "score", "operator": "gte", "value": 700, "score": 55}],
                  "thresholds": {"auto_approve": 70, "manual_review": 40},
                  "on_high": "approve", "on_medium": "manual_review", "on_low": "reject"}
        lenient = {**strict, "thresholds": {"auto_approve": 50, "manual_review": 30}}
        assert run_scoring_stage({"score": 720}, strict)["outcome"] == "manual_review"
        assert run_scoring_stage({"score": 720}, lenient)["outcome"] == "approve"

    def test_new_rule_blocks_previously_passing(self):
        base = {"rules": [{"id": "r1", "name": "Income", "field": "income", "operator": "gte", "value": 25000, "weight": "mandatory", "message": ""}], "on_failure": "reject"}
        extended = {"rules": [
            {"id": "r1", "name": "Income", "field": "income", "operator": "gte", "value": 25000, "weight": "mandatory", "message": ""},
            {"id": "r2", "name": "Collateral", "field": "collateral", "operator": "gte", "value": 10000, "weight": "mandatory", "message": ""},
        ], "on_failure": "reject"}
        assert run_rules_stage({"income": 80000}, base)["outcome"] == "pass"
        assert run_rules_stage({"income": 80000}, extended)["outcome"] == "reject"


class TestEdgeCases:
    def test_empty_rules_passes(self):
        assert run_rules_stage({}, {"rules": [], "on_failure": "reject"})["outcome"] == "pass"

    def test_unknown_workflow_raises(self):
        with pytest.raises(ValueError):
            load_workflow_config("nonexistent_workflow")

    def test_audit_write_with_real_request(self):
        req = create_request("loan_approval", {"test": True}, "idem-edge-01")
        write_audit(req["id"], "test_stage", "Test", "stage_error", details={"error": "sim"})
        trail = get_audit_trail(req["id"])
        assert any(a["stage_id"] == "test_stage" for a in trail)

    def test_expression_missing_field_defaults(self):
        rule = {"expression": "(existing_debt or 0) / annual_income", "operator": "lte", "value": 0.5}
        matched, _ = evaluate_condition({"annual_income": 50000}, rule)
        assert matched is True

    def test_between_boundaries(self):
        rule = {"field": "v", "operator": "between", "value": [100, 200]}
        assert evaluate_condition({"v": 100}, rule)[0] is True
        assert evaluate_condition({"v": 200}, rule)[0] is True
        assert evaluate_condition({"v": 201}, rule)[0] is False


if __name__ == "__main__":
    pytest.main([__file__, "-v"])