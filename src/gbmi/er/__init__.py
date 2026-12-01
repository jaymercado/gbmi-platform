"""Entity resolution, version 1 (blueprint 8.8; week 4 plan 3.3).

GDELT names organisations as free text. Entity resolution decides, for each distinct
organisation string, whether the string names one company of the universe. The modules
``normalise``, ``cascade``, ``fuzzy`` and ``version`` hold pure functions without a database and
without a lake.
"""
