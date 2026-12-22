"""Whether this test run has row-level security enabled on every guarded table (#992)."""

import os

_value = os.environ.get("MAVEDB_TEST_ENABLE_RLS", "")
if _value not in ("", "1"):
    raise ValueError(f"MAVEDB_TEST_ENABLE_RLS must be 1 or unset, not {_value!r}")

ENABLE_RLS = _value == "1"
"""Set by ``MAVEDB_TEST_ENABLE_RLS=1``: the test template is built with RLS enabled on every guarded table."""
