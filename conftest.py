"""Makes operators/ importable from tests/ regardless of invocation directory
-- mirrors spotify_dag.py's own sys.path.append("/opt/airflow/operators")
for its (container-only) runtime environment."""
import os
import sys
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "operators"))

# operators/spotify_secrets.py holds real credentials and is gitignored, but
# main.py -> postgres_connect.py imports it at module scope, so importing
# main.py at all fails outside the container. Tests must never need real
# credentials, so register a stub before any test imports main. A real
# spotify_secrets on sys.path (i.e. in the container) wins -- this only fills
# the gap when it's absent.
try:
    import spotify_secrets  # noqa: F401
except ModuleNotFoundError:
    # Every name any module imports from spotify_secrets, per
    #   grep -rn "from spotify_secrets import" operators/ slack_bot/
    _stub = types.ModuleType("spotify_secrets")
    _stub.spotify_user_id = "test_user"
    _stub.host = "localhost"
    _stub.port = "5432"
    _stub.dbname = "test"
    _stub.pg_user = "test"
    _stub.pg_password = "test"
    _stub.base_64 = "test_base_64"
    _stub.refresh_token = "test_refresh_token"
    sys.modules["spotify_secrets"] = _stub
