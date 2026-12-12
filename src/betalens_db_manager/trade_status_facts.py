"""Minimal trusted read model; evidence remains in the ingestion archive."""
from .canonical import CanonicalTable, _f

DAILY = CanonicalTable('trade_status_daily', '每日交易状态',
    '完整校验后可直接读取的交易状态事实', '资产、证券和交易日一行', (
        _f('asset_type', 'text', '资产类型', nullable=False),
        _f('security_code', 'text', '证券代码', nullable=False),
        _f('trade_date', 'date', '交易日期', nullable=False),
        _f('is_tradable', 'integer', '交易状态'),
        _f('status_code', 'text', '状态原因', nullable=False),
        _f('import_task_id', 'text', '导入批次', nullable=False),
        _f('ingested_at', 'timestamp', '实际入库时间', nullable=False),
    ), ('asset_type', 'security_code', 'trade_date'))

CONTEXT = CanonicalTable('trade_status_context', '交易状态上下文',
    '导入校验后的证券生命周期和暂停上市事件', '每证券一行', (
        _f('security_code', 'text', '证券代码', nullable=False),
        _f('list_date', 'date', '上市日期'),
        _f('delist_date', 'date', '退市日期'),
        _f('listing_pause_events', 'text', '暂停上市事件 JSON', nullable=False),
        _f('import_task_id', 'text', '导入批次', nullable=False),
        _f('ingested_at', 'timestamp', '实际入库时间', nullable=False),
    ), ('security_code',))


def listing_events(events):
    """Normalize accepted event payloads against their validated business row."""
    import json
    result=[]
    for row in events:
        if row['event_type'] not in {'listing_paused','listing_resumed'}:continue
        payload=json.loads(row.get('event_payload') or '{}')
        required=dict(code=row['security_code'],event_type=row['event_type'],effective_from=row['valid_from'])
        if any(key in payload and payload[key]!=value for key,value in required.items()):
            raise ValueError('暂停上市事件载荷与业务字段冲突')
        result.append({**payload,**required})
    return result


def context_rows(scope, revision, previous=()):
    """Update small business context without losing earlier pause events."""
    import json
    from .util import digest, dumps
    old = {r['security_code']: r for r in previous}
    codes = dict(scope.get('evidence', {}).get('observations', {}).get('lifecycle', {}))
    for row in scope['rows']:
        if row['security_code'] in codes and any(codes[row['security_code']].get(k) != row.get(k)
                                               for k in ('list_date', 'delist_date')):
            raise ValueError('交易状态上下文生命周期与每日事实不一致')
        codes[row['security_code']] = row
    events = {}
    for event in scope.get('evidence', {}).get('listing_pause_events', []):
        from datetime import date
        if (not isinstance(event, dict) or event.get('code') not in codes
                or event.get('event_type') not in {'listing_paused', 'listing_resumed'}):
            raise ValueError('暂停上市上下文缺少有效证券或事件类型')
        effective = event.get('effective_from', '')
        if not isinstance(effective, str) or date.fromisoformat(effective).isoformat() != effective:
            raise ValueError('暂停上市上下文缺少精确生效日期')
        events.setdefault(event['code'], []).append(event)
    for code, row in sorted(codes.items()):
        known = json.loads(old.get(code, {}).get('listing_pause_events') or '[]')
        # A refreshed effective month replaces that month's event assertions.
        month = scope['selector']['month']
        known = [e for e in known if str(e.get('effective_from', ''))[:7] != month]
        combined = {digest(e): e for e in [*known, *events.get(code, [])]}
        yield dict(security_code=code, list_date=row.get('list_date'),
            delist_date=row.get('delist_date'),
            listing_pause_events=dumps(sorted(combined.values(), key=digest)),
            import_task_id=revision['import_task_id'], ingested_at=revision['ingested_at'])
