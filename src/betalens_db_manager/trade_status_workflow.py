"""Normal table-update workflow for governed trading facts.

No reconciliation schedule or cross-table trigger lives here. Each explicit
request acquires only its date/code range, then publishes verified facts.
Historical repairs use the same publish_month entry point.
"""
from collections import defaultdict
from copy import deepcopy
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import re
import uuid

from .trade_status_rules import (FORMAT, RULE_VERSION, MIN_DATE, PIT_BASIS,
    scope_id, month_bounds, scope, event_row, compile_security)
from .reference_contracts import GOVERNANCE_CONTRACT_HASH
from .util import digest, dumps, now, parse_date, atomic_json

REVISION = 'trade-status-v1'
CODE = r'(?:\d{6}|T\d{5,6})\.(SH|SZ|BJ)'


def months(start, end):
    first = start[:7]
    while first <= end[:7]:
        yield first
        first = month_bounds(first)[1][:7]


def compile_plan(service, value):
    from .pipeline_options import DEFAULTS, options
    from .retrieval import request_rate, tushare_policy
    from .source_registry import source_identity
    allowed={'tables','table','asset_types','start_date','end_date','targets','codes','mode',
             'source_id','sources','requests_per_minute','parent_task_id','parameters'} | set(DEFAULTS)
    if set(value)-allowed:raise ValueError('交易状态请求包含未登记字段')
    selected=value.get('tables') or [value.get('table')]
    if selected != ['trade_status_daily']:
        raise ValueError('交易状态治理请单独选择 trade_status_daily 更新；其他表可独立更新')
    if value.get('source_id','tushare') not in {None,'tushare'} or value.get('sources',['tushare']) != ['tushare']:
        raise ValueError('交易状态治理当前使用 Tushare 来源')
    if value.get('parameters'):
        raise ValueError('交易状态治理不接受覆盖完整性范围的自定义参数')
    assets=value.get('asset_types',['stock'])
    if 'stock' not in assets:raise ValueError('交易状态治理需要股票范围')
    if set(assets)-{'stock','fund','index'}:raise ValueError('资产范围无效')
    start=parse_date(value.get('start_date') or MIN_DATE)
    yesterday=datetime.now(ZoneInfo('Asia/Shanghai')).date()-timedelta(days=1)
    end=parse_date(value.get('end_date') or yesterday.isoformat())
    if start.isoformat()<MIN_DATE or start>end or end>yesterday:
        raise ValueError('交易状态治理日期须从 2005-01-01 起，且不超过最近完整自然日')
    codes=value.get('codes',[])
    if not isinstance(codes,list) or any(not isinstance(c,str) or not re.fullmatch(CODE,c) for c in codes):
        raise ValueError('股票代码需要境内市场后缀')
    targets=value.get('targets') or ['postgres','clickhouse']
    if not isinstance(targets,list) or not targets or set(targets)-{'postgres','clickhouse'}:
        raise ValueError('目标库无效')
    req={**options(value),'tables':['trade_status_daily'],'asset_types':['stock'],
         'start_date':str(start),'end_date':str(end),'codes':list(dict.fromkeys(codes)),
         'targets':list(dict.fromkeys(targets)),'source_id':'tushare','sources':['tushare'],
         'mode':'refresh_source','requests_per_minute':request_rate(value.get('requests_per_minute',service.settings.requests_per_minute))}
    # This table's existing update action always completes its backend publication.
    req['auto_commit']=True
    roots=[]
    def add(endpoint,parameters,dependency=False):
        roots.append(dict(source_id='tushare',endpoint=endpoint,parameters=parameters,
                          strategy='reference_scope',dependency_only=dependency))
    for status in ('L','D','P','G','UN'):add('stock_basic',{'list_status':status},True)
    add('bse_mapping',{},True)
    for month in months(str(start),str(end)):
        lo,hi=month_bounds(month)
        first=max(lo,str(start));last=min(str(end),(date.fromisoformat(hi)-timedelta(days=1)).isoformat())
        for exchange in ('SSE','SZSE'):
            add('trade_cal',dict(exchange=exchange,start_date=first.replace('-',''),end_date=last.replace('-','')),True)
        for code in req['codes'] or [None]:
            add('suspend_d',dict(start_date=first.replace('-',''),end_date=last.replace('-',''),
                                **({'ts_code':code} if code else {})))
    endpoints={r['endpoint'] for r in roots}|{'daily'}
    service.sources.refresh()
    contracts={'tushare:'+e:deepcopy(service.sources.endpoint('tushare',e)) for e in endpoints}
    return dict(revision=REVISION,pipeline_version=2,request=req,requests=roots,
        governance_format=FORMAT,mapping_version=RULE_VERSION,contract_hash=GOVERNANCE_CONTRACT_HASH,
        source_identity=source_identity(service.sources.values['tushare']),source_contracts=contracts,
        retrieval_policies={k:tushare_policy(k.split(':')[1],5000) for k in contracts},
        parent_task_id=value.get('parent_task_id'),warnings=[{'table':'trade_status_daily',
            'note':'治理后的历史生效日事实 PIT；下载及发布时间保留真实时间；仅处理本次请求范围'}])


def validate_task(service, item):
    from .source_registry import identity_matches
    plan=item['plan']
    if plan.get('revision')!=REVISION or plan.get('mapping_version')!=RULE_VERSION or plan.get('contract_hash')!=GOVERNANCE_CONTRACT_HASH:
        raise ValueError('交易状态治理合同已变化，请建立关联任务')
    service.sources.refresh()
    if not identity_matches(service.sources.values.get('tushare',{}),plan['source_identity']):
        raise ValueError('交易状态查询来源身份已变化')
    for key, contract in plan['source_contracts'].items():
        source,endpoint=key.split(':',1)
        if digest(service.sources.endpoint(source,endpoint))!=digest(contract):
            raise ValueError('交易状态源字段合同已变化')


def _day(value):
    return parse_date(value).isoformat() if value else None


def normalize_bundles(request, bundles):
    """Compact source observations; raw exact values remain in SHA archives."""
    from .trade_status_rules import positive
    statuses={b['parameters'].get('list_status') for b in bundles if b['endpoint']=='stock_basic' and b['complete']}
    if not {'L','D','P','G','UN'}<=statuses:raise ValueError('历史股票清单分区不完整')
    if not any(b['endpoint']=='bse_mapping' and b['complete'] for b in bundles):
        raise ValueError('北交所代码映射覆盖不完整')
    life={};aliases={};calendar=defaultdict(dict);events=[];trades=defaultdict(list)
    event_days=defaultdict(set);quote_days=defaultdict(set);receipts=[];stamps=[];quote_values={}
    for b in bundles:
        receipts.append({k:b[k] for k in ('endpoint','parameters','archive_sha','complete','downloaded_at')})
        stamps.append(b['downloaded_at'])
        if b['endpoint']=='stock_basic':
            for row in b['rows']:
                code=row.get('ts_code')
                if not code or not re.fullmatch(CODE,code):continue
                value=dict(list_date=_day(row.get('list_date')),delist_date=_day(row.get('delist_date')),
                           list_status=row.get('list_status'))
                if code in life and life[code]!=value:value['conflict']=True
                life[code]=value
        elif b['endpoint']=='bse_mapping' and b['complete']:
            for row in b['rows']:
                old,new=row.get('o_code'),row.get('n_code')
                if old and new:
                    if old in aliases and aliases[old]!=new:raise ValueError('北交所证券映射冲突')
                    aliases[old]=new
    for b in bundles:
        endpoint=b['endpoint'];p=b['parameters']
        if endpoint=='trade_cal' and b['complete']:
            first=_day(p['start_date']);last=_day(p['end_date'])
            expected={(date.fromisoformat(first)+timedelta(days=n)).isoformat()
                      for n in range((date.fromisoformat(last)-date.fromisoformat(first)).days+1)}
            if {_day(r['cal_date']) for r in b['rows']}!=expected or len(b['rows'])!=len(expected):
                raise ValueError('交易日历自然日覆盖不连续')
            for row in b['rows']:
                day=_day(row['cal_date']);exchange=row.get('exchange') or p['exchange']
                if exchange != p['exchange']:
                    raise ValueError('交易日历未遵守交易所筛选')
                value=dict(is_open=int(row['is_open']),previous_trade_date=_day(row.get('pretrade_date')))
                if value['is_open'] not in {0,1}:raise ValueError('日历开市标志无效')
                if day in calendar[exchange] and calendar[exchange][day]!=value:raise ValueError('交易日历冲突')
                calendar[exchange][day]=value
        elif endpoint=='suspend_d':
            if b['complete']:
                first=_day(p.get('start_date') or p.get('trade_date'));last=_day(p.get('end_date') or p.get('trade_date'))
                cursor=date.fromisoformat(first)
                while cursor.isoformat()<=last:
                    event_days[p.get('ts_code') or '__market__'].add(cursor.isoformat());cursor+=timedelta(days=1)
            for row in b['rows'] if b['complete'] else []:
                day=_day(row['trade_date'])
                if not first <= day <= last or p.get('ts_code') and row['ts_code'] != p['ts_code']:
                    raise ValueError('停复牌响应超出请求范围')
                if day<MIN_DATE:continue
                code=aliases.get(row['ts_code'],row['ts_code'])
                if code not in life:life[code]={'conflict':True,'list_date':None,'delist_date':None}
                events.append(event_row(code,row['suspend_type'],day,timing=row.get('suspend_timing'),
                    payload=row,downloaded_at=b['downloaded_at'],source_record_hash=digest(row)))
        elif endpoint=='daily':
            day=_day(p['trade_date'])
            if b['complete']:quote_days[p.get('ts_code') or '__market__'].add(day)
            for row in b['rows'] if b['complete'] else []:
                if _day(row['trade_date']) != day or p.get('ts_code') and row['ts_code'] != p['ts_code']:
                    raise ValueError('行情响应超出请求范围')
                code=aliases.get(row['ts_code'],row['ts_code'])
                current=(row.get('close'),row.get('vol'))
                identity=(code,day)
                if identity in quote_values and quote_values[identity]!=current:raise ValueError('同一证券行情响应冲突')
                quote_values[identity]=current
                if positive(current[0]) and positive(current[1]):trades[code].append(day)
    first=parse_date(request['start_date']);last=parse_date(request['end_date'])
    expected={(first+timedelta(days=n)).isoformat() for n in range((last-first).days+1)}
    if any(not expected <= set(calendar.get(exchange,{})) for exchange in ('SSE','SZSE')):
        raise ValueError('沪深交易日历请求范围覆盖不完整')
    if len(set(aliases.values()))!=len(aliases):raise ValueError('北交所映射不是唯一对应')
    for old,new in aliases.items():
        if new in life:
            life[old]=deepcopy(life[new]);trades[old]=list(trades.get(new,[]))
    alias_events=[]
    reverse_aliases={new:old for old,new in aliases.items()}
    for event in events:
        if event['security_code'] in reverse_aliases:
            clone={**event,'security_code':reverse_aliases[event['security_code']]}
            clone['record_id']=digest(clone);alias_events.append(clone)
    events.extend(alias_events)
    selected=request['codes'] or sorted(life)
    return dict(lifecycle={c:life.get(c,{'conflict':True}) for c in selected},calendar=dict(calendar),
        events=events,real_trades=dict(trades),event_days={c:sorted(d) for c,d in event_days.items()},
        quote_days={c:sorted(d) for c,d in quote_days.items()},
        receipts=receipts,downloaded_at=max(stamps),start_date=request['start_date'],end_date=request['end_date'],
        requested_codes=selected,aliases=aliases)


class TradeStatusWorkflow:
    def __init__(self, service):self.s=service

    def plan(self, value):
        plan=compile_plan(self.s,value)
        item=self.s.state.create_job(plan,self.s.settings.fingerprint)
        self.s.state.log(item['id'],'governed_trade_status_task_created',request=plan['request'])
        return item

    def attach_confirmed_events(self, job, events):
        """Freeze accepted business events; no retrospective document gate."""
        from .reference_contracts import TABLES, MODULE_TABLE
        item=self.s.state.job(job)
        if item['status']!='planned' or item['plan'].get('revision')!=REVISION:
            raise ValueError('确认事件仅可绑定尚未执行的治理任务')
        allowed={f['name'] for f in TABLES[MODULE_TABLE['trading_events']].fields}
        clean=[]
        for event in events:
            if set(event)-allowed:raise ValueError('确认事件包含未登记字段')
            if event['valid_from']<MIN_DATE:raise ValueError('不接受 2005 年前确认事件作为治理锚点')
            clean.append(event)
        path=self.s.settings.state_dir/'trade-status-cache'/job/'confirmed-events.json'
        content={'events':clean};fingerprint=digest(content)
        previous=item['plan'].get('confirmed_events')
        if previous and previous['sha256']!=fingerprint:raise ValueError('确认事件已绑定，不能替换')
        atomic_json(path,content)
        self.s.state.replace_plan(job,{**item['plan'],'confirmed_events':{'path':str(path),'sha256':fingerprint}})
        return self.s.state.job(job,metadata_only=True)

    def attach_frozen_suspensions(self, job, manifest):
        """Bind independently audited monthly source partitions to a task."""
        item=self.s.state.job(job)
        if item['status']!='planned' or item['plan'].get('revision')!=REVISION:
            raise ValueError('冻结停复牌归档仅可绑定尚未执行的治理任务')
        if manifest.get('start_date')!=item['plan']['request']['start_date'] or manifest.get('end_date')!=item['plan']['request']['end_date']:
            raise ValueError('冻结归档日期范围与治理任务不一致')
        body={k:v for k,v in manifest.items() if k!='sha256'}
        if digest(body)!=manifest.get('sha256'):
            raise ValueError('冻结停复牌归档清单哈希不匹配')
        previous=item['plan'].get('frozen_suspensions')
        if previous and previous['sha256']!=manifest['sha256']:
            raise ValueError('冻结停复牌归档已绑定，不能替换')
        root=self.s.settings.state_dir/'trade-status-cache'/job/'frozen-suspensions'
        root.mkdir(parents=True,exist_ok=True)
        paths={}
        for month,packet in manifest.get('months',{}).items():
            if month not in set(months(manifest['start_date'],manifest['end_date'])):
                raise ValueError('冻结归档包含任务范围外月份')
            content={'month':month,'rows':packet['rows'],'downloaded_at':packet['downloaded_at'],
                     'archive_sha':packet['archive_sha'],'partition_sha256':packet['partition_sha256']}
            if digest(content)!=packet.get('sha256'):
                raise ValueError('冻结月份包哈希不匹配: '+month)
            path=root/(month+'.json');atomic_json(path,{**content,'sha256':packet['sha256']});paths[month]=str(path)
        expected=set(months(manifest['start_date'],manifest['end_date']))
        if set(paths)!=expected:
            raise ValueError('冻结停复牌归档月份不连续')
        proof={'sha256':manifest['sha256'],'path':str(root/'manifest.json'),'months':paths,
               'packet_hashes':{m:p['sha256'] for m,p in manifest['months'].items()}}
        atomic_json(Path(proof['path']),manifest)
        self.s.state.replace_plan(job,{**item['plan'],'frozen_suspensions':proof})
        return self.s.state.job(job,metadata_only=True)

    def accepted_events(self,item):
        proof=item['plan'].get('confirmed_events')
        if not proof:return []
        value=json.loads(Path(proof['path']).read_text())
        if digest(value)!=proof['sha256']:raise ValueError('确认事件归档哈希不匹配')
        return value['events']

    def frozen_suspension_bundle(self,item,month,request):
        proof=item['plan'].get('frozen_suspensions')
        if not proof:return None
        path=proof['months'].get(month)
        if not path:raise ValueError('冻结停复牌归档缺少月份: '+month)
        packet=json.loads(Path(path).read_text())
        if (packet.get('month')!=month
                or digest({k:v for k,v in packet.items() if k!='sha256'})!=proof['packet_hashes'][month]):
            raise ValueError('冻结停复牌月份包损坏: '+month)
        return {'endpoint':'suspend_d','parameters':request['parameters'],'rows':packet['rows'],
                'source_id':'tushare','source_name':'tushare','downloaded_at':packet['downloaded_at'],
                'complete':True,'reason':'','archive_sha':packet['archive_sha'],
                'frozen_partition_sha256':packet['partition_sha256']}

    def snapshot(self,target,month,module='trade_status'):
        from .reference_storage import ReferenceStore
        return ReferenceStore(self.s,target).snapshot(scope_ids=[scope_id(module,month)])

    def prior_seed(self,target,month):
        previous=(date.fromisoformat(month+'-01')-timedelta(days=1)).isoformat()[:7]
        if previous<'2005-01':return {}
        old=self.snapshot(target,previous);result={}
        for item in old['scopes']:
            for row in old['rows']:
                days=[d for d in item['evidence']['open_days'].get(row['security_code'],[]) if row['valid_from']<=d<row['valid_to']]
                if days and (row['security_code'] not in result or result[row['security_code']]['trade_date']<max(days)):
                    result[row['security_code']]={**row,'trade_date':max(days)}
        return result

    def compile_month(self, month, observations, previous, confirmed, seeds):
        """Merge prior governed observations without enlarging acquisition."""
        new=observations;selected=set(new['requested_codes'])
        lo,hi=month_bounds(month)
        first=max(lo,new['start_date']);last=min(new['end_date'],(date.fromisoformat(hi)-timedelta(days=1)).isoformat())
        # Each published scope is a bounded monthly snapshot. Cross-month
        # continuity is represented only by the prior target's final open-day
        # seed, so evidence size does not grow with the age of the history.
        old=previous or {}
        if old.get('identity_routes') and not new.get('identity_routes'):
            from .historical_identity import route_observations
            new=route_observations(new,old['identity_routes'])
        data={'lifecycle':deepcopy(old.get('lifecycle',{})),
              'calendar':{x:{d:v for d,v in days.items() if lo<=d<hi}
                          for x,days in old.get('calendar',{}).items()},
              'real_trades':{c:[d for d in days if lo<=d<hi]
                             for c,days in old.get('real_trades',{}).items()},
              'coverage':{c:{d:v for d,v in days.items() if lo<=d<hi}
                          for c,days in old.get('coverage',{}).items()},
              'aliases':{**old.get('aliases',{}),**new.get('aliases',{})}}
        # Historical source-code reuse is an effective-date contract, distinct
        # from permanent aliases. Retain its provenance with every snapshot.
        routes = {digest(r):r for r in [*old.get('identity_routes', []), *new.get('identity_routes', [])]}
        if routes:
            from .historical_identity import validate_routes
            validate_routes(list(routes.values()))
            data['identity_routes'] = list(routes.values())
        data['lifecycle'].update(deepcopy(new['lifecycle']))
        for exchange,days in new['calendar'].items():
            data['calendar'].setdefault(exchange,{}).update({d:v for d,v in days.items() if first<=d<=last})
        for code in selected:
            event_days=set(new['event_days'].get('__market__',[])) | set(new['event_days'].get(code,[]))
            quote_days=set(new['quote_days'].get('__market__',[])) | set(new['quote_days'].get(code,[]))
            exchange='SZSE' if code.endswith('.SZ') else 'SSE'
            cover=data['coverage'].setdefault(code,{})
            for day,cal in new['calendar'].get(exchange,{}).items():
                if first<=day<=last:
                    cover[day]=dict(calendar=True,events=day in event_days,quotes=day in quote_days,
                                    previous_trade_date=cal['previous_trade_date'])
            data['real_trades'][code]=sorted({d for d in data['real_trades'].get(code,[]) if not first<=d<=last} |
                                            {d for d in new['real_trades'].get(code,[]) if first<=d<=last})
        # Refresh only requested observations; retain other dates/securities.
        events=[e for e in confirmed if e['valid_from']<hi and (e.get('valid_to') or '9999-12-31')>lo and
                (e['event_type'] not in {'S','R'} or e['security_code'] not in selected or
                 not first<=e['valid_from']<=last)]
        events.extend(e for e in new['events'] if e['security_code'] in selected and
                      e['valid_from']<hi and (e.get('valid_to') or '9999-12-31')>lo)
        def clean_event(e):
            payload=e.get('event_payload')
            payload=json.loads(payload) if isinstance(payload,str) else (payload or {})
            extra={'downloaded_at':e['downloaded_at']} if e.get('downloaded_at') else {}
            if e.get('source_record_hash'):extra['source_record_hash']=e['source_record_hash']
            return event_row(e['security_code'],e['event_type'],e['valid_from'],e.get('valid_to'),
                timing=e.get('raw_timing'),basis=e['confirmation_basis'],payload=payload,**extra)
        deduplicated={digest((e['security_code'],e['event_type'],e['valid_from'],e.get('valid_to'),
            e.get('raw_timing'),e['confirmation_basis'],e.get('event_payload'))):clean_event(e) for e in events}
        events=list(deduplicated.values())
        receipts={digest(r):r for r in [*old.get('receipts',[]),*new['receipts']]}
        data['downloaded_at']=new['downloaded_at'];data['receipts']=list(receipts.values())
        data['pit_semantics']=PIT_BASIS
        seed_values={c:{k:r.get(k) for k in ('trade_date','is_tradable','anchor_date','continuation_eligible')} for c,r in seeds.items()}
        event_values=[{k:e.get(k) for k in ('security_code','event_type','valid_from','valid_to',
            'raw_timing','confirmation_basis','event_payload')} for e in events]
        input_hash=digest({'observations':{k:v for k,v in data.items() if k not in {'downloaded_at','receipts'}},
                           'events':sorted(event_values,key=digest),'seeds':seed_values,'rule':RULE_VERSION})
        events_by_code=defaultdict(list)
        for e in events:events_by_code[e['security_code']].append(e)
        rows=[];open_days={}
        for code,life in sorted(data['lifecycle'].items()):
            exchange='SZSE' if code.endswith('.SZ') else 'SSE'
            days=sorted(d for d,cal in data['calendar'].get(exchange,{}).items()
                        if lo<=d<hi and cal['is_open']==1 and d in data['coverage'].get(code,{}))
            open_days[code]=days
            quotes={d:{'close':1,'volume':1} for d in data['real_trades'].get(code,[])}
            intervals,_=compile_security(code,days,life,events_by_code.get(code,[]),
                quotes,data['coverage'].get(code,{}),seed=seeds.get(code),input_digest=input_hash)
            for row in intervals:
                row.update(record_id=digest(row),source_endpoint='governed_trade_status',
                    event_date=row['valid_from'],downloaded_at=new['downloaded_at'],
                    availability_basis=PIT_BASIS,available_at=None,data_quality_status='verified')
            rows.extend(intervals)
        event_scope=scope('trading_events',month,events,{'pit_semantics':PIT_BASIS,'input_digest':input_hash})
        from .trade_status_facts import listing_events
        status_scope=scope('trade_status',month,rows,{'pit_semantics':PIT_BASIS,'open_days':open_days,
            'observations':data,'input_digest':input_hash,
            'listing_pause_events':listing_events(events)})
        return event_scope,status_scope

    def publish_month(self, job, month, observations):
        """Public normalized-import entry; frozen cache and exact target heads."""
        from .target_lanes import target_lanes
        item=self.s.state.job(job,metadata_only=True);targets=item['plan']['request']['targets']
        path=self.s.settings.state_dir/'trade-status-cache'/job/(month+'.json')
        if path.exists():
            packet=json.loads(path.read_text())
            if packet['observation_hash']!=digest(observations):raise ValueError('同一任务月份已绑定不同治理输入')
        else:
            packet={'observation_hash':digest(observations),'targets':{}}
        results=[];failures=[];ready=[]
        def failed(target,exc):
            outcome=dict(task_id=job,target=target,month=month,status='failed',reason=self.s.safe_error(exc))
            self.s.state.ledger_put('trade_status_month_result',job+':'+target+':'+month,outcome)
            failures.append(outcome)
        # Freeze each target's intent before starting either independent lane.
        for target in targets:
            try:
                if target not in packet['targets']:
                    packet['targets'][target]=self.prepare_month_target(target,month,observations)
                    atomic_json(path,packet)
                ready.append(target)
            except InterruptedError:
                raise
            except Exception as exc:
                failed(target,exc)
        def publish(target):
            values=[]
            self.publish_month_target(job,month,observations,packet['targets'][target],target,values)
            return values
        # Use the same two bounded target lanes as the ordinary pipeline. Both
        # finish before a failure is reported; a peer's publication stays valid.
        for lane in target_lanes(ready,publish):
            self.s.state.log(job,'governed_target_lane_finished',month=month,target=lane.target,
                             elapsed_ms=lane.elapsed_ms,status='failed' if lane.error else 'completed')
            if isinstance(lane.error,InterruptedError):raise lane.error
            if lane.error:failed(lane.target,lane.error)
            else:results.extend(lane.value)
        if failures:raise ValueError('交易状态月份未全部完成: '+dumps(failures))
        return results

    def prepare_month_target(self,target,month,observations):
        old=self.snapshot(target,month);ev=self.snapshot(target,month,'trading_events')
        previous_month=(date.fromisoformat(month+'-01')-timedelta(days=1)).isoformat()[:7]
        adjacent=self.snapshot(target,previous_month,'trading_events')['rows'] if previous_month>='2005-01' else []
        active=[e for e in adjacent if e['event_type'] not in {'S','R','listing_resumed','market_open'} and
                (e.get('valid_to') or '9999-12-31')>month_bounds(month)[0]]
        previous=next((s['evidence'].get('observations') for s in old['scopes']),None)
        events,states=self.compile_month(month,observations,previous,ev['rows']+active,self.prior_seed(target,month))
        # Direct readers trust stored facts. Determine changes on the write
        # side, including lifecycle/boundary changes outside refreshed codes.
        def signatures(rows):
            result=defaultdict(list)
            fields=('valid_from','valid_to','is_tradable','reason','list_date','delist_date')
            for row in rows:
                result[row['security_code']].append(tuple(str(row[k]) if k in {'valid_from','valid_to','list_date','delist_date'}
                    and row.get(k) is not None else row.get(k) for k in fields))
            return {code:sorted(values,key=repr) for code,values in result.items()}
        before,after=signatures(old['rows']),signatures(states['rows'])
        changed={code for code in before.keys()|after.keys() if before.get(code)!=after.get(code)}
        def contexts(snapshot):
            from .trade_status_facts import context_rows
            result={}
            for scoped in snapshot:
                for row in context_rows(scoped,{'import_task_id':'comparison','ingested_at':'comparison'}):
                    result[row['security_code']] = (str(row['list_date']) if row['list_date'] else None,
                        str(row['delist_date']) if row['delist_date'] else None,row['listing_pause_events'])
            return result
        old_context=contexts([{**s,'rows':[r for r in old['rows'] if r['scope_id']==s['scope_id']]} for s in old['scopes']])
        new_context=contexts([states])
        changed.update(code for code in old_context.keys()|new_context.keys()
                       if old_context.get(code)!=new_context.get(code))
        old_days={code:days for s in old['scopes'] for code,days in s.get('evidence',{}).get('open_days',{}).items()}
        new_days=states['evidence']['open_days']
        if any(set(days)-set(new_days.get(code, [])) for code,days in old_days.items()):
            raise ValueError('交易状态刷新不得缩减已导入覆盖；须先显式撤回对应事实')
        changed.update(code for code in old_days.keys()|new_days.keys() if old_days.get(code)!=new_days.get(code))
        changed.update(observations['requested_codes'])
        return {'scopes':[events,states],
            'projection_codes':sorted(changed),
            'heads':{**ev['heads'],**old['heads']},'revision_ids':{m:uuid.uuid4().hex for m in ('trading_events','trade_status')}}

    def publish_month_target(self,job,month,observations,entry,target,results):
        from .reference_storage import ReferenceStore
        from .trade_status_projection import project
        item=self.s.state.job(job,metadata_only=True);store=ReferenceStore(self.s,target)
        for scoped in entry['scopes']:
            self.s.state.check_cancel(job)
            module=scoped['module'];rid=entry['revision_ids'][module]
            rev=dict(revision_id=rid,import_task_id=job,task_id=job,attempt_id=job,target=target,
                module=module,format=FORMAT,mapping_version=RULE_VERSION,source_name='governed',
                source_id='governed',downloaded_at=observations['downloaded_at'],
                request={**item['plan']['request'],'codes':observations['requested_codes'],
                         'projection_codes':entry.get('projection_codes',observations['requested_codes']),
                         'start_date':month_bounds(month)[0],
                         'end_date':(date.fromisoformat(month_bounds(month)[1])-timedelta(days=1)).isoformat()})
            key=job+':'+target+':'+module+':'+month
            self.s.state.ledger_put('reference_revision',key,rev)
            store.stage(rev,[scoped]);verified=store.verify(rid)
            if not verified['verified']:raise ValueError('治理状态目标库读回失败')
            self.s.state.log(job,'governed_month_verified',target=target,module=module,month=month,rows=verified['row_count'])
        for scoped in entry['scopes']:
            module=scoped['module'];rid=entry['revision_ids'][module]
            event=store.publish(rid,{scoped['scope_id']:entry['heads'].get(scoped['scope_id'])})
            result=dict(task_id=job,target=target,module=module,month=month,status='published',revision_id=rid,publication=event)
            self.s.state.ledger_put('reference_result',job+':'+target+':'+module+':'+month,result)
            results.append(result)
        result=project(self.s,target,job,entry['revision_ids']['trade_status'])
        self.s.state.ledger_put('trade_status_month_result',job+':'+target+':'+month,dict(task_id=job,month=month,status='completed',**result))
        self.s.state.log(job,'governed_daily_projection_verified',month=month,**result)

    def run(self,item):
        from .downloader import TaskDownloader
        from .reference_service import ReferenceWorkflow
        from .pipeline_store import PipelineStore
        job=item['id'];plan=item['plan'];req=plan['request']
        accepted=self.accepted_events(item)
        self.s.state.ensure_execution(job);self.s.state.update_job(job,status='running',cancel=0,error=None)
        self.s.source.active_job=job;self.s.source.requests_per_minute=req['requests_per_minute']
        self.s.source.retrieval_policies=plan['retrieval_policies']
        dependencies=[r for r in plan['requests'] if r['dependency_only']]
        with TaskDownloader(self.s,self.s.state.job(job)) as downloader:
            errors=downloader.run(dependencies,workers=req['download_workers'])
        if errors:raise ValueError('股票清单或日历依赖拉取失败')
        current=self.s.state.job(job);depitem={**current,'plan':{**plan,'requests':dependencies}}
        bundles=ReferenceWorkflow(self.s).bundles(depitem)
        if any(not b['complete'] for b in bundles):raise ValueError('股票清单或日历覆盖不完整')
        open_days=sorted({_day(r['cal_date']) for b in bundles if b['endpoint']=='trade_cal' for r in b['rows'] if r['is_open']==1})
        daily=[dict(source_id='tushare',endpoint='daily',parameters={'trade_date':d.replace('-',''),
               **({'ts_code':code} if code else {})},strategy='reference_scope',dependency_only=False)
               for d in open_days for code in req['codes'] or [None]]
        roots=[r for r in plan['requests'] if r['endpoint']!='daily']+daily
        plan={**plan,'requests':roots};self.s.state.replace_plan(job,plan)
        store=PipelineStore(self.s.state)
        results=[]
        for month in months(req['start_date'],req['end_date']):
            marker='governed-month:'+month
            old=store.get(job,marker)
            if old and old['status']=='completed':
                results.extend(old['result']['results']);continue
            # A frozen month is retried verbatim even if a source cache was
            # subsequently removed. Never redownload into an existing intent.
            frozen_month=self.s.settings.state_dir/'trade-status-cache'/job/('observations-'+month+'.json')
            if frozen_month.exists():
                observations=json.loads(frozen_month.read_text())
                published=self.publish_month(job,month,observations);results.extend(published)
                store.finish(job,marker,{'results':published});continue
            store.put(job,marker,'normalize',{'month':month});store.claim(job,marker)
            chosen=[r for r in roots if not r['dependency_only'] and
                    (r['parameters'].get('trade_date') or r['parameters'].get('start_date',''))[:6]==month.replace('-','')]
            frozen=next((r for r in chosen if r['endpoint']=='suspend_d'),None)
            if frozen and item['plan'].get('frozen_suspensions'):
                chosen=[r for r in chosen if r['endpoint']!='suspend_d']
            with TaskDownloader(self.s,self.s.state.job(job)) as downloader:
                errors=downloader.run(chosen,workers=req['download_workers'])
            if errors:raise ValueError(f'{month} 交易状态源数据拉取失败: '+errors[0]['error'])
            current=self.s.state.job(job)
            scoped={**current,'plan':{**plan,'requests':chosen}}
            month_dependencies=[b for b in bundles if b['endpoint']!='trade_cal' or
                b['parameters']['start_date'][:6]==month.replace('-','')]
            acquired=ReferenceWorkflow(self.s).bundles(scoped)
            if frozen and item['plan'].get('frozen_suspensions'):
                imported=self.frozen_suspension_bundle(item,month,frozen)
                acquired.append(imported)
            lo,hi=month_bounds(month)
            monthly_request={**req,'start_date':max(lo,req['start_date']),
                'end_date':min(req['end_date'],(date.fromisoformat(hi)-timedelta(days=1)).isoformat())}
            observations=normalize_bundles(monthly_request,month_dependencies+acquired)
            observations['events'].extend(e for e in accepted if e['valid_from']<hi and
                (e.get('valid_to') or '9999-12-31')>lo)
            atomic_json(frozen_month,observations)
            published=self.publish_month(job,month,observations);results.extend(published)
            store.finish(job,marker,{'results':published})
        self.s.state.ledger_put('reference_task_result',job,{'task_id':job,'status':'completed','results':results,'finished_at':now()})
        self.s.state.update_job(job,status='completed',error=None)
        return self.s.state.job(job)

    def rollback(self,job,targets=None):
        from .trade_status_projection import restore
        from .reference_storage import ReferenceStore
        item=self.s.state.job(job,metadata_only=True);targets=targets or item['plan']['request']['targets']
        if not targets or set(targets)-set(item['plan']['request']['targets']):raise ValueError('回退目标无效')
        rollback=self.s.state.create_job({'revision':'trade-status-rollback-v1','pipeline_version':2,
            'pipeline_parent':job,'request':{**item['plan']['request'],'targets':targets}},self.s.settings.fingerprint)
        results=[]
        for target in targets:
            try:
                restore(self.s,job,target,rollback['id'])
                for rev in self.s.state.ledger_rows('reference_revision',job):
                    if rev['target']!=target:continue
                    store=ReferenceStore(self.s,target)
                    # A staged-only revision is never spuriously revoked.
                    with store._read() as conn:events=store._control(conn,revision_ids=[rev['revision_id']])[2]
                    if any(e['event_type']=='publish' for e in events):store.revoke(rev['revision_id'],rollback['id'])
                results.append({'target':target,'status':'revoked'})
            except Exception as exc:results.append({'target':target,'status':'failed','reason':self.s.safe_error(exc)})
        status='rolled_back' if all(r['status']=='revoked' for r in results) and set(targets)==set(item['plan']['request']['targets']) else 'partially_rolled_back'
        self.s.state.update_job(job,status=status)
        self.s.state.update_job(rollback['id'],status='completed' if all(r['status']=='revoked' for r in results) else 'partial')
        result={'task_id':job,'rollback_task_id':rollback['id'],'status':status,'results':results}
        self.s.state.ledger_put('reference_rollback',rollback['id'],result)
        return result
