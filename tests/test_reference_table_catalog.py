"""Opening the reference catalog must not trigger historical verification."""
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from betalens_db_manager import reference_api
from betalens_db_manager.reference_contracts import MODULE_TABLE


@pytest.mark.parametrize('clickhouse_unavailable', [False, True])
def test_catalog_lists_deployment_without_scanning_history(monkeypatch, clickhouse_unavailable):
    class Store:
        def __init__(self, target):
            self.target = target

        def _exists(self, name):
            if self.target == 'clickhouse' and clickhouse_unavailable:
                raise RuntimeError('database offline')
            return name != MODULE_TABLE['trade_status']

        def snapshot(self, **kwargs):
            raise AssertionError('catalog loaded unbounded history')

    monkeypatch.setattr(reference_api.ReferenceWorkflow, 'store', lambda self, target: Store(target))
    service = SimpleNamespace(safe_error=lambda exc: str(exc))
    app = FastAPI()
    reference_api.install_routes(app, service, lambda value: value)
    response = TestClient(app).get('/api/reference/tables')
    assert response.status_code == 200
    rows = response.json()
    assert len(rows) == 2 * len(MODULE_TABLE)
    for row in rows:
        unavailable = row['target'] == 'clickhouse' and clickhouse_unavailable
        expected = 'unavailable' if unavailable else 'not_deployed' if row['module'] == 'trade_status' else 'ready'
        assert row['status'] == expected
        assert row['error'] == ('database offline' if unavailable else None)
        assert row['coverage_checked'] is False
        assert all(row[key] is None for key in ('rows', 'history_rows', 'trusted_scopes',
                                               'first_date', 'last_date', 'last_ingested_at'))
