"""Nornir runner plugin that runs tasks on a Ray cluster."""

from importlib.metadata import version

__version__ = version("nornir-ray")

__all__ = ["__version__"]
