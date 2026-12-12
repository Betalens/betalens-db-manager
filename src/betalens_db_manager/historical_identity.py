"""Effective-date ownership shared by quotes, factors and source events.

An exchange code is not a permanent security identity. Adjustment normalization
is local to an identity segment; merger consideration belongs in corporate
actions and must never be inferred from two adjacent prices.
"""
from datetime import date, timedelta
from decimal import Decimal

from .trade_status_rules import positive
from .util import digest, parse_date


def validate_routes(routes):
    required = {'source_code', 'security_code', 'valid_from', 'valid_to',
                'adjustment_segment', 'documents'}
    result = []
    for raw in routes:
        if set(raw) != required or not raw['documents'] or not raw['adjustment_segment']:
            raise ValueError('历史证券归属缺少明确边界、复权区段或凭证')
        lo, hi = raw['valid_from'], raw['valid_to']
        if date.fromisoformat(lo).isoformat() != lo or hi is not None and (
                date.fromisoformat(hi).isoformat() != hi or hi <= lo):
            raise ValueError('历史证券归属边界无效')
        result.append({**raw, 'route_id': digest(raw)})
    for i, left in enumerate(result):
        for right in result[i+1:]:
            if (left['source_code'] == right['source_code']
                    and left['valid_from'] < (right['valid_to'] or '9999-12-31')
                    and right['valid_from'] < (left['valid_to'] or '9999-12-31')):
                raise ValueError('同一源代码的历史归属重叠')
            if (left['adjustment_segment'] == right['adjustment_segment']
                    and left['security_code'] != right['security_code']):
                raise ValueError('不同主体不能共享复权区段')
    return result


def route_records(rows, routes, *, date_field='trade_date', code_field='ts_code'):
    """Use the same function for raw quotes, adjustment factors and S/R rows."""
    routes = validate_routes(routes); result = []; seen = {}
    for raw in rows:
        day = parse_date(raw[date_field]).isoformat()
        candidates = [r for r in routes if r['source_code'] == raw[code_field]
                      and r['valid_from'] <= day < (r['valid_to'] or '9999-12-31')]
        if len(candidates) != 1:
            raise ValueError('源记录日期无唯一历史证券归属: ' + str(raw[code_field]) + ' ' + day)
        route = candidates[0]
        row = dict(security_code=route['security_code'], trade_date=day,
            source_code=raw[code_field], adjustment_segment=route['adjustment_segment'],
            route_id=route['route_id'], source_record=dict(raw), source_record_hash=digest(raw))
        key = (row['security_code'], day, raw.get('suspend_type'), raw.get('suspend_timing'))
        if key in seen and seen[key] != row['source_record_hash']:
            raise ValueError('历史归属后出现冲突源记录')
        if key not in seen: result.append(row)
        seen[key] = row['source_record_hash']
    return result


def adjusted_quotes(quotes, factors, *, anchor='last'):
    """Normalize raw factors inside each security/segment, without filling gaps.

    ``last`` produces a front-adjusted segment, ``first`` a back-adjusted
    segment. The baseline is returned explicitly; no cross-segment return or
    source factor continuity is implied. Missing factors fail closed.
    """
    if anchor not in {'first', 'last'}:
        raise ValueError('复权基准无效')
    by_factor = {}
    for row in factors:
        key = (row['security_code'], row['adjustment_segment'], row['trade_date'])
        value = row['source_record'].get('adj_factor')
        if key in by_factor or not positive(value):
            raise ValueError('复权因子缺失、重复或无效')
        by_factor[key] = Decimal(str(value))
    groups = {}
    for row in quotes:
        groups.setdefault((row['security_code'], row['adjustment_segment']), []).append(row)
    result = []
    for (code, segment), rows in sorted(groups.items()):
        rows = sorted(rows, key=lambda r:r['trade_date'])
        base_day = rows[0 if anchor == 'first' else -1]['trade_date']
        try: base = by_factor[code, segment, base_day]
        except KeyError: raise ValueError('复权基准日缺少同主体因子') from None
        for row in rows:
            key = (code, segment, row['trade_date'])
            if key not in by_factor or not positive(row['source_record'].get('close')):
                raise ValueError('行情缺少同主体当日复权因子或有效价格')
            adjusted = Decimal(str(row['source_record']['close'])) * by_factor[key] / base
            result.append({**row, 'adjusted_close': str(adjusted),
                'factor': str(by_factor[key]), 'normalization_factor': str(base),
                'normalization_date': base_day, 'adjustment_basis': anchor + '_within_identity_segment'})
    return result


def route_observations(observations, routes):
    """Reuse published ownership on subsequent ordinary market refreshes.

    A virtual-code-only query cannot authenticate the underlying historical
    source. Reject it before compilation instead of erasing earlier evidence.
    """
    from copy import deepcopy
    routes=validate_routes(routes); selected=set(observations['requested_codes'])
    value={**observations, 'real_trades':deepcopy(observations['real_trades']),
           'event_days':deepcopy(observations['event_days']),
           'quote_days':deepcopy(observations['quote_days']), 'events':deepcopy(observations['events'])}
    for route in routes:
        source,code=route['source_code'],route['security_code']
        if code not in selected or code==source:continue
        lo=max(observations['start_date'],route['valid_from'])
        hi=min(observations['end_date'],str(date.fromisoformat(route['valid_to'])-timedelta(days=1))
               if route['valid_to'] else '9999-12-31')
        if lo>hi:continue
        exchange='SZSE' if code.endswith('.SZ') else 'SSE'
        days={d for d,c in observations['calendar'].get(exchange,{}).items() if lo<=d<=hi and c['is_open']}
        for field in ('event_days','quote_days'):
            covered=set(observations[field].get('__market__',[])) | set(observations[field].get(source,[]))
            if not days<=covered:
                raise ValueError('历史证券刷新必须查询实际源代码 '+source+' 的完整事件和行情')
            value[field][code]=sorted(set(value[field].get(code,[])) | days)
        value['real_trades'][code]=sorted({d for d in value['real_trades'].get(code,[]) if not lo<=d<=hi}
            | {d for d in observations['real_trades'].get(source,[]) if lo<=d<=hi})
        # Source observations remain in their archive. Event payloads retain the
        # original identifier; normalized event ownership changes only by date.
        for event in value['events']:
            if event['security_code']==source and lo<=event['valid_from']<=hi:
                event['security_code']=code
    value['identity_routes']=[{k:v for k,v in r.items() if k!='route_id'} for r in routes]
    return value
