import nornir_ray


def test_package_exposes_version() -> None:
    assert nornir_ray.__version__
