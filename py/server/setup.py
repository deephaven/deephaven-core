#
#  Copyright (c) 2016-2021 Deephaven Data Labs and Patent Pending
#
import os
import pathlib

from packaging.version import parse as parse_version
from setuptools import find_namespace_packages, setup


def _get_readme() -> str:
    # The directory containing this file
    HERE = pathlib.Path(__file__).parent
    # The text of the README file
    return (HERE / "README.md").read_text(encoding="utf-8")


def _normalize_version(java_version) -> str:
    partitions = java_version.partition("-")
    regular_version = partitions[0]
    local_segment = partitions[2]
    python_version = (
        f"{regular_version}+{local_segment}" if local_segment else regular_version
    )
    return str(parse_version(python_version))


def _compute_version():
    return _normalize_version(os.environ["DEEPHAVEN_VERSION"])


setup(
    name="deephaven-core",
    version=_compute_version(),
    description="Deephaven Engine Python Package",
    long_description=_get_readme(),
    long_description_content_type="text/markdown",
    packages=find_namespace_packages(
        exclude=("tests", "tests.*", "integration-tests", "test_helper")
    ),
    url="https://deephaven.io/",
    author="Deephaven Data Labs",
    author_email="python@deephaven.io",
    license="Deephaven Community License",
    test_loader="unittest:TestLoader",
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Intended Audience :: Science/Research",
        "License :: Other/Proprietary License",
        "Programming Language :: Python",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3 :: Only",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "Programming Language :: Python :: 3.14",
        "Programming Language :: Python :: 3.15",
        "Programming Language :: Python :: Free Threading :: 3 - Stable",
    ],
    keywords="Deephaven Development",
    python_requires=">=3.10",
    install_requires=[
        "jpy>=2.3.0",
        "deephaven-plugin>=0.6.0",
        "numpy>=1.24.0",
        "pandas>=2.3.0",
        "pyarrow>=19.0.0",
    ],
    extras_require={
        "autocomplete": ["jedi==0.19.1", "docstring_parser>=0.16"],
        "numba": ["numba>=0.59.0"],
    },
    entry_points={
        "deephaven.plugin": [
            "registration_cls = deephaven.pandasplugin:PandasPluginRegistration"
        ]
    },
    package_data={"deephaven": ["py.typed"], "deephaven_internal": ["py.typed"]},
)
