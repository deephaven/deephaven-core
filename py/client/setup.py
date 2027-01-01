#
#  Copyright (c) 2016-2021 Deephaven Data Labs and Patent Pending
#
import os
import pathlib

from packaging.version import parse as parse_version
from setuptools import find_namespace_packages, setup


def _get_readme() -> str:
    # The directory containing this file
    here = pathlib.Path(__file__).parent
    # The text of the README file
    return (here / "README.md").read_text(encoding="utf-8")


def _normalize_version(java_version):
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
    name="pydeephaven",
    version=_compute_version(),
    description="The Deephaven Python Client",
    long_description=_get_readme(),
    long_description_content_type="text/markdown",
    packages=find_namespace_packages(
        exclude=("tests", "examples", "docs.source", "build")
    ),
    url="https://deephaven.io/",
    license="Apache-2.0",
    author="Deephaven Data Labs",
    author_email="python@deephaven.io",
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: Apache Software License",
        "Programming Language :: Python",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3 :: Only",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "Programming Language :: Python :: 3.14",
        "Programming Language :: Python :: 3.15",
    ],
    python_requires=">=3.10",
    install_requires=[
        "pyarrow>=19.0.0",
        # The generated code in deephaven_core/proto fails to import with a grpcio or protobuf older than the version it
        # was generated with. Raise these two minimums whenever that code is regenerated with newer versions.
        "grpcio>=1.76.0",
        "protobuf>=6.31.1",
        "numpy>=1.24.0",
        "pandas>=2.3.0",
    ],
    package_data={"pydeephaven": ["py.typed"]},
)
