from importlib.metadata import version

import stafett


def test_version_matches_package_metadata() -> None:
    assert stafett.__version__ == version("stafett")
