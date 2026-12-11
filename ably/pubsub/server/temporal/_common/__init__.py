"""The parts of the Temporal integration shared by its workflow side and its worker side.

Workflow code imports these modules, so they must stay deterministic: they import only the
standard library and ``temporalio``, and do no I/O.
"""
