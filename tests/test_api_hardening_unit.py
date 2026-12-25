#!/usr/bin/env python3
import json
import os
import unittest

from fastapi import HTTPException
from pydantic import ValidationError

os.environ.setdefault("DB_PASS", "unit-test-only")

from streaming_pipeline.api.audit import (  # noqa: E402
    anonymize_client_ip,
    sanitize_audit_endpoint,
    sanitize_audit_params,
)
from streaming_pipeline.api.main import (  # noqa: E402
    _build_dob_condition,
    _validate_province_code,
    app,
)
from streaming_pipeline.api.models import BatchLookupRequest  # noqa: E402


class AuditHardeningTests(unittest.TestCase):
    def test_dynamic_identifier_is_removed_from_endpoint(self):
        self.assertEqual(
            sanitize_audit_endpoint("/api/v1/ca-nhan/001234567890"),
            "/api/v1/ca-nhan/{ma}",
        )
        self.assertEqual(
            sanitize_audit_endpoint("/api/v1/ca-nhan/tim-kiem"),
            "/api/v1/ca-nhan/tim-kiem",
        )

    def test_sensitive_params_are_presence_only(self):
        raw = {
            "ma": "001234567890",
            "ho_ten": "NGUYEN VAN A",
            "ngay_sinh": "19900101",
            "ma_tinh": "001",
            "page": 2,
            "page_size": 20,
        }
        encoded = json.dumps(sanitize_audit_params(raw), ensure_ascii=False)
        self.assertNotIn("001234567890", encoded)
        self.assertNotIn("NGUYEN VAN A", encoded)
        self.assertNotIn("19900101", encoded)
        self.assertEqual(sanitize_audit_params(raw)["page"], 2)
        self.assertEqual(sanitize_audit_params(raw)["ngay_sinh"]["precision"], 8)

    def test_client_ip_is_anonymized(self):
        self.assertEqual(anonymize_client_ip("192.168.10.27"), "192.168.10.0")


class InputValidationTests(unittest.TestCase):
    def test_openapi_contract_builds(self):
        schema = app.openapi()
        self.assertEqual(schema["info"]["version"], "1.1.0")
        self.assertIn("/api/v1/ca-nhan/tim-kiem", schema["paths"])

    def test_invalid_calendar_month_and_day_are_rejected(self):
        for value in ("199013", "20230229"):
            with self.subTest(value=value), self.assertRaises(HTTPException) as ctx:
                _build_dob_condition(value)
            self.assertEqual(ctx.exception.status_code, 400)

    def test_valid_leap_day_is_accepted(self):
        sql, params = _build_dob_condition("20240229")
        self.assertEqual(sql, "ngay_sinh = %s")
        self.assertEqual(params, ["20240229"])

    def test_province_must_be_exactly_three_digits(self):
        self.assertEqual(_validate_province_code(" 001 "), "001")
        for value in ("ABC", "01", "0001", "0 1"):
            with self.subTest(value=value), self.assertRaises(HTTPException) as ctx:
                _validate_province_code(value)
            self.assertEqual(ctx.exception.status_code, 400)

    def test_batch_does_not_coerce_number_to_string(self):
        with self.assertRaises(ValidationError):
            BatchLookupRequest(ma_danh_sach=[123456])


if __name__ == "__main__":
    unittest.main(verbosity=2)
