"""Deterministic historical-effective trading facts, independent of transport.

Coverage is affirmative evidence, including empty responses. Missing evidence
never creates a normal day or a suspension anchor. All dates are ISO dates.
"""
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation

from .util import digest, dumps

RULE_VERSION = 'governed-trade-status-v2'
SUPPORTED_RULE_VERSIONS = {'governed-trade-status-v1', RULE_VERSION}
FORMAT = 'governed-trade-status-month-v1'
PIT_BASIS = 'governed_historical_effective_date'
MIN_DATE = '2005-01-01'


def month_bounds(month):
    first = date.fromisoformat(month + '-01')
    last = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
    return first.isoformat(), last.isoformat()


def scope_id(module, month):
    return digest({'module': module, 'selector': {'market': 'CN_A', 'month': month}})


def positive(value):
    try:
        number = Decimal(str(value))
        return number.is_finite() and number > 0
    except (ValueError, TypeError, InvalidOperation):
        return False


def historical_context_event(code, life, calendar, events, quotes, coverage, *, boundary=MIN_DATE, receipts=()):
    """Project a proven pre-boundary suspension onto the first output day.

    Context is never a daily output or a fabricated source S. Every natural
    date from the actual S through the first output open day must be covered;
    a restart, a real trade, a lifecycle boundary or a broken calendar rejects
    the context. Callers authenticate the source receipts before normalization.
    """
    if boundary < MIN_DATE or not receipts:
        raise ValueError('历史上下文缺少边界或来源凭证')
    opened = sorted(d for d, c in calendar.items() if d >= boundary and c.get('is_open') == 1)
    if not opened:
        raise ValueError('历史上下文缺少首个治理交易日')
    first = opened[0]
    candidates = [e for e in events if e.get('security_code') == code
                  and e.get('event_type') == 'S' and e['valid_from'] < boundary]
    if not candidates:
        raise ValueError('历史上下文缺少边界前真实停牌事件')
    anchor = max(candidates, key=lambda e: e['valid_from'])
    start = anchor['valid_from']
    if (life.get('conflict') or not life.get('list_date') or life['list_date'] > start
            or life.get('delist_date') and life['delist_date'] <= first):
        raise ValueError('历史上下文跨越证券生命周期边界')
    cursor = date.fromisoformat(start); prior = None
    relevant = [e for e in events if start <= e['valid_from'] <= first]
    if any(e.get('security_code') != code for e in relevant):
        raise ValueError('历史上下文证券不一致')
    if any(e.get('event_type') in {'R', 'listing_resumed', 'market_open'} or e.get('conflict') for e in relevant):
        raise ValueError('历史上下文存在复牌或冲突事件')
    while cursor.isoformat() <= first:
        day = cursor.isoformat(); cal = calendar.get(day)
        if not cal or cal.get('is_open') not in {0, 1}:
            raise ValueError('历史上下文日历有缺口')
        if prior and cal.get('previous_trade_date') != prior:
            raise ValueError('历史上下文前交易日链断裂')
        quote = quotes.get(day, {})
        if quote.get('conflict') or positive(quote.get('close')) and positive(quote.get('volume')):
            raise ValueError('历史上下文存在成交或行情冲突')
        if cal['is_open']:
            if not all(coverage.get(day, {}).get(k) for k in ('calendar', 'events', 'quotes')):
                raise ValueError('历史上下文查询覆盖不完整')
            prior = day
        cursor += timedelta(days=1)
    if not calendar[start]['is_open']:
        raise ValueError('停牌锚点不是开市日')
    payload = dict(source_anchor=anchor, original_anchor_date=start,
                   context_from=start, context_through=first, boundary=boundary,
                   context_digest=digest(dict(calendar=calendar, events=events, quotes=quotes, coverage=coverage)),
                   receipts=list(receipts), projection='validated_context_at_output_boundary')
    return event_row(code, 'suspension', boundary,
        (date.fromisoformat(first) + timedelta(days=1)).isoformat(),
        basis='validated_historical_context', payload=payload)


def effective_events(events):
    """Retain raw rows; adjudicate only individually identified source events.

    An accepted official restriction may correct an erroneous source restart.
    It cannot suppress a quote, an unrelated date, another security, or another
    confirmed business event. The document's meaning is accepted upstream.
    """
    import json
    suppressed = set()
    for event in events:
        payload = event.get('event_payload') or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
        corrections = payload.get('supersedes', [])
        if not corrections:
            continue
        if (event.get('confirmation_basis') != 'verified_official_announcement'
                or event.get('event_type') not in {'suspension', 'listing_paused'}
                or not payload.get('documents')):
            raise ValueError('来源事件裁定缺少已确认公告依据')
        for correction in corrections:
            if (set(correction) != {'security_code', 'event_type', 'valid_from', 'source_record_hash'}
                    or correction['event_type'] != 'R'
                    or correction['security_code'] != event['security_code']
                    or not event['valid_from'] <= correction['valid_from'] < (event.get('valid_to') or '9999-12-31')):
                raise ValueError('来源事件裁定越界')
            matches = [e for e in events if all(e.get(k) == v for k, v in correction.items())
                       and e.get('confirmation_basis') == 'source_event']
            # An interval is copied to each overlapping month; the identified
            # raw event can legitimately belong to a different month.
            if not matches:
                continue
            suppressed.update(id(e) for e in matches)
    return [e for e in events if id(e) not in suppressed]


def decide(day, life, events, quote, coverage, previous=None):
    """One open day. ``previous`` must be the immediately preceding open day."""
    listed, delisted = life.get('list_date'), life.get('delist_date')
    def result(value, reason, anchor=None, carry=False):
        return dict(is_tradable=value, reason=reason, anchor_date=anchor,
                    continuation_eligible=int(carry))
    if day < MIN_DATE:
        raise ValueError('交易状态治理仅支持 2005-01-01 起')
    if life.get('list_status') == 'UN' and not listed and not life.get('conflict'):
        return result(-1, 'not_yet_listed')
    if life.get('conflict') or not listed:
        return result(None, 'identity_or_lifecycle_unknown')
    if day < listed or delisted and day >= delisted:
        return result(-1, 'before_listing' if day < listed else 'delisted')
    if not coverage.get('calendar'):
        return result(None, 'calendar_coverage_incomplete')
    if any(e.get('conflict') for e in events) or quote.get('conflict'):
        return result(None, 'evidence_conflict')
    events = effective_events(events)
    kinds = {e['event_type'] for e in events}
    real = positive(quote.get('close')) and positive(quote.get('volume'))
    complete = all(coverage.get(k) for k in ('calendar','events','quotes'))
    confirmed = [e for e in events if e['event_type'] in {'suspension','listing_paused'}]
    restart = bool(kinds & {'R','listing_resumed'})
    market_open = [e for e in events if e['event_type'] == 'market_open']
    if market_open and (confirmed or 'S' in kinds):
        return result(None, 'market_open_restriction_conflict')
    # An explicit paired restriction contradicting actual trading/restart is
    # unknown. A source intraday S plus real trade is an ordinary daily block.
    if confirmed and (real or restart):
        return result(None, 'confirmed_restriction_conflict')
    if confirmed:
        anchor = min(e['valid_from'] for e in confirmed)
        return result(0, 'confirmed_listing_pause' if 'listing_paused' in kinds
                      else 'confirmed_suspension', anchor, complete)
    if 'S' in kinds:
        carry = complete and not restart and not real
        return result(0, 'source_S_R' if restart else 'source_S', day if carry else None, carry)
    if not coverage.get('events'):
        return result(None, 'event_coverage_incomplete')
    if not coverage.get('quotes'):
        return result(None, 'quote_coverage_incomplete')
    if real:
        return result(1, 'observed_trade')
    if market_open:
        import json
        for event in market_open:
            payload = event.get('event_payload') or {}
            if isinstance(payload, str): payload = json.loads(payload)
            if (event.get('confirmation_basis') != 'verified_market_observation'
                    or payload.get('turnover') != 0 or not payload.get('documents')):
                raise ValueError('正常开市零成交缺少明确来源观察')
        return result(1, 'confirmed_market_open_zero_turnover')
    if restart:
        return result(None, 'resumption_without_actual_trade')
    if previous and previous.get('continuation_eligible') and previous.get('anchor_date', MIN_DATE) >= MIN_DATE:
        return result(0, 'anchored_no_trade_continuation', previous['anchor_date'], True)
    return result(None, 'no_trade_without_anchor')


def compile_security(code, days, life, events, quotes, coverage, *, seed=None, input_digest=''):
    """Compile chronological open days; holidays do not break continuity."""
    if days != sorted(set(days)) or any(d < MIN_DATE for d in days):
        raise ValueError('交易日必须唯一、有序且不早于 2005-01-01')
    by_day = defaultdict(list)
    for event in events:
        if event['valid_from'] < MIN_DATE:
            continue
        for day in days:
            if event['valid_from'] <= day < (event.get('valid_to') or '9999-12-31'):
                by_day[day].append(event)
    daily = []
    previous = seed
    for day in days:
        prior = coverage.get(day, {}).get('previous_trade_date')
        if not prior or not previous or previous.get('trade_date') != prior:
            previous = None
        row = decide(day, life, by_day[day], quotes.get(day, {}), coverage.get(day, {}), previous)
        row.update(security_code=code, trade_date=day)
        daily.append(row); previous = row
    intervals = []
    for index, row in enumerate(daily):
        business = {k: v for k, v in row.items() if k != 'trade_date'}
        business.update(list_date=life.get('list_date'), delist_date=life.get('delist_date'),
                        rule_version=RULE_VERSION, input_digest=input_digest)
        end = days[index+1] if index+1 < len(days) else (date.fromisoformat(row['trade_date'])+timedelta(days=1)).isoformat()
        if intervals and {k:v for k,v in intervals[-1].items() if k not in {'valid_from','valid_to'}} == business:
            intervals[-1]['valid_to'] = end
        else:
            intervals.append(dict(business, valid_from=row['trade_date'], valid_to=end))
    return intervals, daily


def scope(module, month, rows, evidence):
    return dict(scope_id=scope_id(module,month), module=module, format=FORMAT,
                selector={'market':'CN_A','month':month}, rows=rows,
                complete=True, reasons=[], evidence=evidence, dependencies=[])


def event_row(code, kind, first, last=None, timing=None, basis='source_event', payload=None, **provenance):
    if kind not in {'S','R','suspension','listing_paused','listing_resumed','market_open'}:
        raise ValueError('无效交易事件类型')
    if first < MIN_DATE or last is not None and last <= first:
        raise ValueError('交易事件边界无效或早于 2005-01-01')
    if kind in {'S','R','listing_resumed','market_open'} and last is None:
        last = (date.fromisoformat(first)+timedelta(days=1)).isoformat()
    row = dict(security_code=code,event_type=kind,valid_from=first,valid_to=last,
               raw_timing=timing, confirmation_basis=basis, event_payload=dumps(payload or {}),
               event_date=first, source_endpoint='governed_events',
               data_quality_status='verified', available_at=None, availability_basis=None, **provenance)
    row.setdefault('source_record_hash',digest(row))
    row['record_id'] = digest(row)
    return row


def validate_scopes(module, scopes):
    for item in scopes:
        month = item.get('selector',{}).get('month','')
        lo, hi = month_bounds(month)
        if lo < MIN_DATE or item.get('format') != FORMAT or item['scope_id'] != scope_id(module,month):
            raise ValueError('治理范围标识无效')
        if item.get('selector') != {'market':'CN_A','month':month}:
            raise ValueError('治理范围必须为固定市场月份')
        if item.get('module') != module or not item.get('complete'):
            raise ValueError('治理范围模块或完整性无效')
        if module == 'trade_status':
            expected = item.get('evidence',{}).get('open_days')
            if not isinstance(expected, dict):
                raise ValueError('交易状态缺少逐证券交易日覆盖证据')
            for days in expected.values():
                if (not isinstance(days, list) or days != sorted(set(days))
                        or any(not lo <= day < hi or date.fromisoformat(day).isoformat() != day for day in days)):
                    raise ValueError('交易状态交易日必须唯一、有序且位于本月')
            groups = defaultdict(list)
            for row in item['rows']:
                if not lo <= row['valid_from'] < row['valid_to'] <= hi or row.get('is_tradable') not in {-1,0,1,None}:
                    raise ValueError('交易状态区间越界或值无效')
                if row['security_code'] not in expected:
                    raise ValueError('交易状态包含无覆盖证据的证券')
                if row.get('rule_version') not in SUPPORTED_RULE_VERSIONS:
                    raise ValueError('未知交易状态治理规则')
                groups[row['security_code']].append(row)
            for code, days in expected.items():
                values = sorted(groups.get(code,[]),key=lambda r:r['valid_from'])
                if any(a['valid_to'] > b['valid_from'] for a,b in zip(values,values[1:])):
                    raise ValueError('交易状态区间重叠')
                # One sweep per security, even for a long or fragmented history.
                position = 0
                for row in values:
                    if position == len(days) or days[position] < row['valid_from']:
                        raise ValueError('交易状态覆盖存在空洞或多余区间')
                    first = position
                    while position < len(days) and days[position] < row['valid_to']:
                        position += 1
                    if first == position:
                        raise ValueError('交易状态区间没有对应交易日')
                if position != len(days):
                    raise ValueError('交易状态覆盖存在空洞')
        elif module == 'trading_events':
            for row in item['rows']:
                if (row['valid_from'] < MIN_DATE or row['valid_from'] >= hi
                        or row.get('valid_to') is not None and row['valid_to'] <= max(lo,row['valid_from'])
                        or row.get('event_type') not in {'S','R','suspension','listing_paused','listing_resumed','market_open'}):
                    raise ValueError('交易事件不与本月交叠或边界无效')
