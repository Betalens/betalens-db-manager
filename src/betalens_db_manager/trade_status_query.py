"""Bounded browsing of trusted monthly governance snapshots."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from .trade_status_rules import MIN_DATE, scope_id
from .trade_status_workflow import months
from .util import parse_date


def query(service, target, module, code=None, start=None, end=None, limit=100, after=None):
    from .reference_storage import ReferenceStore
    if module not in {'trade_status','trading_events'}:
        raise ValueError('无效交易状态模块')
    first=parse_date(start or MIN_DATE).isoformat()
    last=parse_date(end or (datetime.now(ZoneInfo('Asia/Shanghai')).date()-timedelta(days=1))).isoformat()
    if first>last:raise ValueError('查询起止日期无效')
    offset=int(after or 0)
    if offset<0:raise ValueError('分页偏移无效')
    size=max(1,min(limit,1000)); rows=[]; skipped=0
    store=ReferenceStore(service,target)
    # A page verifies only the selected months, retaining full manifests and
    # source content checks within each selected revision.
    for month in months(max(first,MIN_DATE),last):
        snapshot=store.snapshot(scope_ids=[scope_id(module,month)])
        selected=sorted((r for r in snapshot['rows'] if r.get('module')==module
            and (not code or r.get('security_code')==code)
            and (r.get('valid_to') is None or str(r['valid_to'])>first)
            and str(r['valid_from'])<=last),
            key=lambda r:(r['security_code'],str(r['valid_from']),str(r.get('valid_to') or ''),r['record_id']))
        if skipped+len(selected)<=offset:
            skipped+=len(selected);continue
        rows.extend(selected[max(0,offset-skipped):max(0,offset-skipped)+size+1-len(rows)])
        skipped+=len(selected)
        if len(rows)>size:break
    return {'rows':rows[:size],'next':str(offset+size) if len(rows)>size else None,'trusted_only':True}
