import pytest
from betalens_db_manager.ch_partition import desired_partition_field, live_partition
from betalens_db_manager.clickhouse import ClickHouse
from betalens_db_manager.config import Settings
from test_batched_writes import key_spec


def test_partition_contract_is_based_on_the_date_business_key():
    spec = key_spec()
    db = ClickHouse(Settings())
    assert desired_partition_field(spec) == 'trade_date'
    assert 'PARTITION BY toYYYYMM(trade_date)' in db.ddl(spec)
    actual = {'engine': 'ReplacingMergeTree', 'partition_key': 'toYYYYMM(event_date)'}
    assert live_partition(db, spec, actual=actual) == 'event_date'
    with pytest.raises(ValueError, match='不符'):
        live_partition(db, spec, actual={**actual, 'partition_key': 'toYYYYMM(downloaded_at)'})
