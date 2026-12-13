"""Compiled materialized-view SQL must be byte-identical across processes.

Resolver concept sets are Python ``set`` objects filled in database row
order, so their iteration order can change from one process to the next.
If that order leaks into an ``IN (...)`` list, every run produces different
SQL and "diff the compiled SQL" stops working as a release check.

Each subprocess swaps the database-backed resolver registry for one that
fills the same concept IDs in a random order, then compiles the MVs that
carry the large radiotherapy-procedure ``IN`` list.
"""

from __future__ import annotations

import os
import random
import subprocess
import sys
import textwrap

# A fixed sample of realistic concept IDs. Unlike evenly spaced IDs, these
# collide in the set's hash table, so set iteration order follows insertion
# order, as it does for resolver sets filled from database rows.
FAKE_CONCEPT_IDS = random.Random(20261212).sample(range(4_000_000, 46_000_000), 2572)

_COMPILE_SCRIPT = textwrap.dedent(
    f"""
    import random

    from sqlalchemy.dialects import postgresql

    import omop_constructs.semantics as semantics

    ids = {FAKE_CONCEPT_IDS!r}
    random.SystemRandom().shuffle(ids)  # stands in for unordered DB rows


    class _Resolver:
        @property
        def all_concepts(self):
            return set(ids)


    class _Registry:
        def __getitem__(self, name):
            return _Resolver()


    semantics.registry._get_registry = lambda: _Registry()

    from omop_constructs.alchemy.episodes.fraction_mv import FractionMV
    from omop_constructs.alchemy.episodes.modality_intent_mv import TreatmentIntentMV

    for mv in (TreatmentIntentMV, FractionMV):
        compiled = mv.__mv_select__.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={{"literal_binds": True}},
        )
        print("-- " + mv.__mv_name__)
        print(compiled)
    """
)


def _compile_in_subprocess(hash_seed: str) -> str:
    env = {**os.environ, "PYTHONHASHSEED": hash_seed}
    result = subprocess.run(
        [sys.executable, "-c", _COMPILE_SCRIPT],
        capture_output=True,
        env=env,
        check=False,
        timeout=300,
    )
    assert result.returncode == 0, result.stderr.decode()
    return result.stdout.decode()


def test_mv_select_sql_is_byte_identical_across_processes():
    first = _compile_in_subprocess("1")
    second = _compile_in_subprocess("2")

    assert "-- episode_treatment_mv" in first
    assert "-- fraction_mv" in first
    assert all(str(cid) in first for cid in FAKE_CONCEPT_IDS[:10]), (
        "fake resolver IDs did not reach the IN list"
    )
    assert first == second
