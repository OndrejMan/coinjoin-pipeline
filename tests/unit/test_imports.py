"""Check host imports without installing any of the analyzer images."""

from importlib import import_module
from pkgutil import walk_packages


def test_imports() -> None:
    for name in ("coinjoin_pipeline", "exporters"):
        package = import_module(name)
        for module in walk_packages(package.__path__, name + "."):
            import_module(module.name)


if __name__ == "__main__":
    test_imports()
