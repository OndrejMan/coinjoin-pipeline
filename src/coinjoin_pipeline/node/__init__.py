"""What a PBS job runs on its compute node.

A job script carries these modules with it (``execution.pbs.scripts.package_files``) and
runs them with the node's own ``python3``, so every module here keeps to the standard
library and Python 3.8 syntax and imports only this package and
``exporters.artifact_paths``. The frontend imports them too: it shares the S3 client, the
index lock and the run layout with the jobs. ``tests/unit/test_shipped_modules.py`` holds
the rule.
"""
