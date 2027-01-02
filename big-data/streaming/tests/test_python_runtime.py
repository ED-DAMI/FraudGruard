import pytest

from streaming import require_supported_python


def test_project_python_floor_accepts_declared_runtime():
    assert require_supported_python((3, 11, 7, "final", 0)) == (3, 11)


def test_project_python_floor_rejects_spark_python_38_before_import():
    with pytest.raises(RuntimeError, match="requires Python >=3.11; found 3.8"):
        require_supported_python((3, 8, 18, "final", 0))