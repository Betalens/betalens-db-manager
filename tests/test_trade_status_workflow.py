from copy import deepcopy
from types import SimpleNamespace
import pytest
from betalens_db_manager.config import Settings
from betalens_db_manager.manager import DatabaseManagerService
from betalens_db_manager.trade_status_workflow import TradeStatusWorkflow, normalize_bundles
from betalens_db_manager.trade_status_rules import event_row, validate_scopes
from betalens_db_manager.trade_status_projection import exact_intent
from betalens_db_manager.pipeline import Pipeline
from betalens_db_manager.util import dumps
from test_reference_storage import MemoryStore


def observations(**changes):
    value=dict(lifecycle={'000001.SZ':{'list_date':'1991-04-03','delist_date':None}},
        calendar={'SZSE':{'2020-01-02':{'is_open':1,'previous_trade_date':'2019-12-31'},
                          '2020-01-03':{'is_open':1,'previous_trade_date':'2020-01-02'}}},
        events=[event_row('000001.SZ','S','2020-01-02',downloaded_at='2026-12-09T00:00:00+00:00')],
        real_trades={},event_days={'__market__':['2020-01-02','2020-01-03']},
        quote_days={'__market__':['2020-01-02','2020-01-03']},receipts=[],
        downloaded_at='2026-12-09T00:00:00+00:00',start_date='2020-01-01',end_date='2020-01-03',
        requested_codes=['000001.SZ'])
    return {**value,**changes}


def test_existing_update_action_compiles_and_creates_governed_task_without_retirement_barrier(tmp_path):
    s=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    s.state.ledger_put('suspension_retirement','active',{'active':True})
    request={'tables':['trade_status_daily'],'start_date':'2020-01-02','end_date':'2020-01-03',
             'targets':['postgres'],'asset_types':['stock','fund','index'],'auto_commit':False}
    plan=s.compile(request)
    assert plan['revision']=='trade-status-v1'
    assert plan['request']['auto_commit'] is True
    assert {r['endpoint'] for r in plan['requests']}=={'stock_basic','bse_mapping','trade_cal','suspend_d'}
    assert all(r['parameters'].get('start_date','20200102')>='20200102' for r in plan['requests'])
    item=s.plan(request)
    assert item['plan']['revision']=='trade-status-v1'
    with pytest.raises(ValueError,match='2005'):s.compile({**request,'start_date':'2004-12-31'})


def test_explicit_refresh_replaces_fact_with_unknown_and_later_quote_stops_carry():
    wf=TradeStatusWorkflow(None)
    events,states=wf.compile_month('2020-01',observations(),None,[],{})
    validate_scopes('trade_status',[states])
    assert [r['is_tradable'] for r in states['rows']]==[0,0]
    prior=states['evidence']['observations']
    changed=observations(start_date='2020-01-03',events=[],real_trades={'000001.SZ':['2020-01-03']})
    _,corrected=wf.compile_month('2020-01',changed,prior,events['rows'],{})
    assert [r['is_tradable'] for r in corrected['rows']]==[0,1]
    changed['quote_days']={}
    _,incomplete=wf.compile_month('2020-01',changed,prior,events['rows'],{})
    assert incomplete['rows'][-1]['is_tradable'] is None
    assert incomplete['rows'][-1]['reason']=='quote_coverage_incomplete'


def test_partial_refresh_keeps_other_month_facts_and_bounds_evidence():
    wf=TradeStatusWorkflow(None)
    two=observations(
        lifecycle={'000001.SZ':{'list_date':'1991-04-03','delist_date':None},
                   '000002.SZ':{'list_date':'1991-01-29','delist_date':None}},
        events=[],real_trades={'000001.SZ':['2020-01-02','2020-01-03'],'000002.SZ':['2020-01-02','2020-01-03']},
        requested_codes=['000001.SZ','000002.SZ'])
    two['calendar']['SZSE']['2019-12-31']={'is_open':1,'previous_trade_date':'2019-12-30'}
    _,first=wf.compile_month('2020-01',two,None,[],{})
    prior=first['evidence']['observations']
    assert all('2019-12-31' not in days for days in prior['calendar'].values())
    assert all(d.startswith('2020-01') for days in prior['real_trades'].values() for d in days)
    before={(r['security_code'],r['valid_from']):r['is_tradable'] for r in first['rows']}
    assert set(before.values())=={1}
    # Refresh one security for one day: only that fact may change.
    partial=observations(lifecycle={'000001.SZ':{'list_date':'1991-04-03','delist_date':None}},
        start_date='2020-01-03',end_date='2020-01-03',real_trades={},
        events=[event_row('000001.SZ','S','2020-01-03',downloaded_at='2026-12-09T00:00:00+00:00')])
    events,after=wf.compile_month('2020-01',partial,prior,[],{})
    validate_scopes('trade_status',[after])
    def daily(scope,code):
        out={}
        for row in scope['rows']:
            if row['security_code']!=code:continue
            for day in scope['evidence']['open_days'][code]:
                if row['valid_from']<=day<row['valid_to']:out[day]=row['is_tradable']
        return out
    assert daily(after,'000001.SZ')=={'2020-01-02':1,'2020-01-03':0}
    assert daily(after,'000002.SZ')=={'2020-01-02':1,'2020-01-03':1}
    assert after['evidence']['observations']['lifecycle']['000002.SZ']['list_date']=='1991-01-29'
    assert [e['security_code'] for e in events['rows']]==['000001.SZ']


def test_seed_target_metadata_does_not_change_business_hash():
    wf=TradeStatusWorkflow(None)
    base=dict(trade_date='2019-12-31',is_tradable=0,anchor_date='2019-12-30',continuation_eligible=1)
    first=wf.compile_month('2020-01',observations(events=[]),None,[],{'000001.SZ':{**base,'revision_id':'pg'}})[1]
    second=wf.compile_month('2020-01',observations(events=[]),None,[],{'000001.SZ':{**base,'revision_id':'ch'}})[1]
    assert first['rows']==second['rows']


def test_legacy_confirmed_event_keeps_business_payload_without_document_gate():
    legacy=event_row('000001.SZ','listing_paused','2020-01-02','2020-01-04',basis='accepted_baseline',
        payload={'code':'000001.SZ','event_type':'listing_paused','effective_from':'2020-01-02',
                 'research_available_from':'2020-01-02T00:00:00+08:00'})
    _,states=TradeStatusWorkflow(None).compile_month('2020-01',observations(events=[legacy]),None,[],{})
    assert states['rows'][0]['reason']=='confirmed_listing_pause'
    assert states['evidence']['listing_pause_events'][0]['event_type']=='listing_paused'


def test_exact_projection_can_clear_a_previously_normal_value():
    from betalens_db_manager.canonical import builtin_catalog
    from betalens_db_manager.comparison import typed,row_key
    spec=builtin_catalog()['trade_status_daily']
    old=typed(spec,dict(asset_type='stock',security_code='000001.SZ',trade_date='2020-01-02',
        is_tradable=1,status_source='governed:old:scope'))
    incoming={**old,'is_tradable':None,'status_source':'governed:new:scope'}
    intent=exact_intent(spec,[incoming],{row_key(spec,old):old})
    assert intent['changes'][0]['after']['is_tradable'] is None


def test_minimal_fact_contract_and_context_month_replacement():
    import json
    from betalens_db_manager.trade_status_facts import DAILY, CONTEXT, context_rows
    assert [f['name'] for f in DAILY.fields] == ['asset_type','security_code','trade_date',
        'is_tradable','status_code','import_task_id','ingested_at']
    assert set(CONTEXT.keys) == {'security_code'}
    _,scope=TradeStatusWorkflow(None).compile_month('2020-01',observations(),None,[],{})
    old_event=dict(code='000001.SZ',event_type='listing_paused',effective_from='2019-12-01')
    replaced=dict(code='000001.SZ',event_type='listing_resumed',effective_from='2020-01-02')
    scope['evidence']['listing_pause_events']=[]
    rows=list(context_rows(scope,dict(import_task_id='new',ingested_at='2026-12-11T00:00:00Z'),
        [dict(security_code='000001.SZ',listing_pause_events=dumps([old_event,replaced]))]))
    assert json.loads(rows[0]['listing_pause_events']) == [old_event]
    assert rows[0]['import_task_id'] == 'new'


def test_import_rejects_coverage_shrink_before_publication(monkeypatch):
    wf=TradeStatusWorkflow(None)
    events,scope=wf.compile_month('2020-01',observations(),None,[],{})
    old=dict(scopes=[deepcopy(scope)],rows=deepcopy(scope['rows']),heads={})
    for row in old['rows']:row['scope_id']=scope['scope_id']
    monkeypatch.setattr(wf,'snapshot',lambda target,month,module='trade_status':
        old if module=='trade_status' else dict(rows=[],heads={},scopes=[]))
    monkeypatch.setattr(wf,'prior_seed',lambda *args:{})
    shrunk=deepcopy(scope)
    shrunk['evidence']['open_days']['000001.SZ'].pop()
    monkeypatch.setattr(wf,'compile_month',lambda *args:(events,shrunk))
    with pytest.raises(ValueError,match='不得缩减'):
        wf.prepare_month_target('postgres','2020-01',observations())


def test_empty_open_month_retains_security_context_and_rejects_bad_events():
    from betalens_db_manager.trade_status_facts import context_rows
    revision=dict(import_task_id='new',ingested_at='2026-12-11T00:00:00Z')
    scope=dict(selector={'month':'2020-01'},rows=[],evidence=dict(
        observations={'lifecycle':{'A':{'list_date':'2000-01-01','delist_date':None}}},
        listing_pause_events=[]))
    assert list(context_rows(scope,revision))[0]['security_code']=='A'
    scope['evidence']['listing_pause_events']=[dict(code='other',event_type='listing_paused',effective_from='2020-01-02')]
    with pytest.raises(ValueError,match='有效证券'):
        list(context_rows(scope,revision))


def test_context_change_outside_requested_security_is_projected(monkeypatch):
    wf=TradeStatusWorkflow(None)
    events,scope=wf.compile_month('2020-01',observations(),None,[],{})
    before=deepcopy(scope)
    for row in before['rows']:row['scope_id']=scope['scope_id']
    scope['evidence']['listing_pause_events']=[dict(code='000001.SZ',event_type='listing_resumed',
        effective_from='2020-01-03')]
    old=dict(scopes=[before],rows=before['rows'],heads={})
    monkeypatch.setattr(wf,'snapshot',lambda target,month,module='trade_status':
        old if module=='trade_status' else dict(rows=[],heads={},scopes=[]))
    monkeypatch.setattr(wf,'prior_seed',lambda *args:{})
    monkeypatch.setattr(wf,'compile_month',lambda *args:(events,scope))
    entry=wf.prepare_month_target('postgres','2020-01',observations(requested_codes=[]))
    assert entry['projection_codes']==['000001.SZ']


def test_projection_preconditions_are_compact_and_guard_skipped_rows():
    from betalens_db_manager.canonical import builtin_catalog
    from betalens_db_manager.comparison import typed,row_key,row_hash
    from betalens_db_manager.commit_protocol import remaining_changes,NeedsReconciliation,manifest_rows
    spec=builtin_catalog()['trade_status_daily']
    row=typed(spec,dict(asset_type='stock',security_code='000001.SZ',trade_date='2020-01-02',
        is_tradable=1,status_source='governed:old:scope'))
    intent=exact_intent(spec,[row],{row_key(spec,row):row})
    assert not intent['changes'] and intent['counts']['skipped']==1
    assert manifest_rows(intent)==[{key:row[key] for key in spec.keys}]
    assert intent['checks'][0]['before_hash']==row_hash(spec,row)
    assert remaining_changes(spec,intent,[row])==[]
    with pytest.raises(NeedsReconciliation):
        remaining_changes(spec,intent,[{**row,'is_tradable':None}])
    inserted=exact_intent(spec,[row],{})
    assert inserted['changes'][0]['after']==row
    assert inserted['changes'][0]['after_hash']==row_hash(spec,row)


@pytest.mark.parametrize('target',['postgres','clickhouse'])
def test_projection_capability_authorizes_only_same_objects_and_resets(tmp_path,monkeypatch,target):
    from types import SimpleNamespace
    from betalens_db_manager.canonical import builtin_catalog
    from betalens_db_manager.commit_protocol import NeedsReconciliation
    import betalens_db_manager.pipeline_writer as writer
    from betalens_db_manager.trade_status_projection import apply_intent
    spec=builtin_catalog()['trade_status_daily'];intent={'changes':[],'checks':[]}
    db=object();state=SimpleNamespace(ledger_get=lambda *args:True)
    service=SimpleNamespace(pg=db,ch=db,state=state)
    def apply(actual_db,actual_spec,comparison):
        writer._assert_not_retired(actual_db,actual_spec,state,comparison)
        with pytest.raises(NeedsReconciliation):
            writer._assert_not_retired(actual_db,actual_spec,state,deepcopy(comparison))
        with pytest.raises(NeedsReconciliation):
            writer._assert_not_retired(object(),actual_spec,state,comparison)
        return {'verified':True}
    monkeypatch.setattr(writer,'pg_apply',apply)
    monkeypatch.setattr(writer,'ch_apply',lambda db,state,job,batch,spec,comparison,**kw:apply(db,spec,comparison))
    assert apply_intent(service,target,'job','batch',spec,intent)=={'verified':True}
    assert writer._GOVERNED_INTENT.get() is None
    with pytest.raises(NeedsReconciliation):writer._assert_not_retired(db,spec,state,intent)


class HistorySource:
    def __init__(self): self.calls=[]

    def fetch(self,endpoint,params,fields,archive):
        from datetime import timedelta
        from hashlib import sha256
        import gzip
        from betalens_db_manager.util import parse_date
        self.calls.append((endpoint,deepcopy(params)))
        rows=[]
        if endpoint=='stock_basic' and params['list_status']=='D':
            rows=[dict(ts_code='000001.SZ',symbol='000001',name='历史股票',exchange='SZSE',
                list_status='D',list_date='20000101',delist_date='20200205')]
        if endpoint=='trade_cal':
            d=parse_date(params['start_date'])
            while d<=parse_date(params['end_date']):
                prior=d-timedelta(days=1)
                while prior.weekday()>=5: prior-=timedelta(days=1)
                rows.append(dict(exchange=params['exchange'],cal_date=d.strftime('%Y%m%d'),
                    is_open=int(d.weekday()<5),pretrade_date=prior.strftime('%Y%m%d')))
                d+=timedelta(days=1)
        if endpoint=='suspend_d' and params['start_date']<='20200130'<=params['end_date']:
            rows=[dict(ts_code='000001.SZ',trade_date='20200130',suspend_type='S',suspend_timing=None)]
        if endpoint=='daily' and params['trade_date']=='20200204':
            rows=[dict(ts_code='000001.SZ',trade_date='20200204',open=1,high=1,low=1,close=1,
                       pre_close=1,change=0,pct_chg=0,vol=100,amount=100)]
        offset=int(params.get('offset',0));rows=rows[offset:offset+int(params.get('limit',5000))]
        data=dict(fields=fields,items=[[r.get(f) for f in fields] for r in rows])
        raw=dumps(dict(code=0,data=data)).encode();archive.parent.mkdir(parents=True,exist_ok=True)
        archive.write_bytes(gzip.compress(raw))
        return data,sha256(raw).hexdigest()


def memory_targets(service,monkeypatch):
    import betalens_db_manager.reference_storage as storage
    import betalens_db_manager.trade_status_projection as projection
    from betalens_db_manager.comparison import row_key
    from betalens_db_manager.commit_protocol import remaining_changes
    stores={t:MemoryStore(t) for t in ('postgres','clickhouse')}
    physical={t:{} for t in stores}
    contexts={t:{} for t in stores}
    def target_rows(db,spec):
        target='postgres' if db is service.pg else 'clickhouse'
        return (contexts if spec.name=='trade_status_context' else physical)[target]
    monkeypatch.setattr(storage,'ReferenceStore',lambda service,target:stores[target])
    monkeypatch.setattr(projection,'existing',lambda db,spec,rows:{row_key(spec,r):target_rows(db,spec)[row_key(spec,r)]
        for r in rows if row_key(spec,r) in target_rows(db,spec)})
    def apply(service,target,job,batch,spec,intent,**kwargs):
        live=(contexts if spec.name=='trade_status_context' else physical)[target]
        changes=remaining_changes(spec,intent,list(live.values()))
        for change in changes:
            if change['after'] is None: live.pop(change['row_key'],None)
            else: live[change['row_key']]=change['after']
        return dict(verified=True,applied=len(changes))
    monkeypatch.setattr(projection,'apply_intent',apply)
    return stores,physical


def test_real_download_compile_publish_projection_retry_and_rollback(tmp_path,monkeypatch):
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'),source=HistorySource())
    stores,physical=memory_targets(service,monkeypatch)
    item=service.plan(dict(pipeline_version=2,tables=['trade_status_daily'],start_date='2020-01-30',
        end_date='2020-02-05',targets=['postgres','clickhouse'],download_workers=1))
    result=Pipeline(service).run(item['id'])
    assert result['status']=='completed'
    for target in stores:
        values={str(r['trade_date']):r['is_tradable'] for r in physical[target].values()}
        assert values=={'2020-01-30':0,'2020-01-31':0,'2020-02-03':0,'2020-02-04':1,'2020-02-05':-1}
        assert len(stores[target].snapshot()['heads'])==4
    calls=len(service.source.calls)
    packet=__import__('json').loads((service.settings.state_dir/'trade-status-cache'/item['id']/'observations-2020-02.json').read_text())
    TradeStatusWorkflow(service).publish_month(item['id'],'2020-02',packet)
    assert len(service.source.calls)==calls
    assert TradeStatusWorkflow(service).rollback(item['id'])['status']=='rolled_back'
    assert not any(physical.values())
    assert all(not store.snapshot()['heads'] for store in stores.values())


def test_target_failure_keeps_peer_publication_and_retry_uses_same_intent(tmp_path,monkeypatch):
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    stores,physical=memory_targets(service,monkeypatch)
    stores['clickhouse'].fail_data_once=True
    item=service.plan(dict(tables=['trade_status_daily'],start_date='2020-01-02',end_date='2020-01-03'))
    wf=TradeStatusWorkflow(service)
    with pytest.raises(ValueError,match='未全部完成'):wf.publish_month(item['id'],'2020-01',observations())
    assert physical['postgres'] and not physical['clickhouse']
    heads=stores['postgres'].snapshot()['heads']
    wf.publish_month(item['id'],'2020-01',observations())
    assert stores['postgres'].snapshot()['heads']==heads
    assert len(physical['clickhouse'])==len(physical['postgres'])


def test_month_publication_runs_both_independent_target_lanes(tmp_path,monkeypatch):
    from threading import Barrier
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    item=service.plan(dict(tables=['trade_status_daily'],start_date='2020-01-02',end_date='2020-01-03'))
    workflow=TradeStatusWorkflow(service);barrier=Barrier(2,timeout=5)
    monkeypatch.setattr(workflow,'prepare_month_target',lambda *args:{'frozen':True})
    def publish(job,month,observations,entry,target,results):
        assert entry=={'frozen':True}
        barrier.wait()
        results.append({'target':target})
    monkeypatch.setattr(workflow,'publish_month_target',publish)
    assert workflow.publish_month(item['id'],'2020-01',observations())==[
        {'target':'postgres'},{'target':'clickhouse'}]


def test_frozen_month_hash_blocks_tampered_reimport(tmp_path):
    from betalens_db_manager.util import digest,atomic_json
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    item=service.plan(dict(tables=['trade_status_daily'],start_date='2020-01-02',end_date='2020-01-03'))
    content=dict(month='2020-01',rows=[],downloaded_at='2026-12-09T00:00:00+00:00',archive_sha=['raw'],partition_sha256='partition')
    body=dict(start_date='2020-01-02',end_date='2020-01-03',months={'2020-01':{**content,'sha256':digest(content)}})
    wf=TradeStatusWorkflow(service);wf.attach_frozen_suspensions(item['id'],{**body,'sha256':digest(body)})
    item=service.state.job(item['id'],metadata_only=True)
    query=dict(parameters={'start_date':'20200102','end_date':'20200103'})
    assert wf.frozen_suspension_bundle(item,'2020-01',query)['complete']
    from pathlib import Path
    atomic_json(Path(item['plan']['frozen_suspensions']['months']['2020-01']),{**content,'rows':[{}]})
    with pytest.raises(ValueError,match='损坏'):wf.frozen_suspension_bundle(item,'2020-01',query)


def test_attached_confirmed_and_frozen_inputs_survive_multi_month_run(tmp_path,monkeypatch):
    from betalens_db_manager.util import digest
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'),source=HistorySource())
    stores,physical=memory_targets(service,monkeypatch)
    wf=TradeStatusWorkflow(service)
    item=wf.plan(dict(pipeline_version=2,tables=['trade_status_daily'],start_date='2020-01-30',
        end_date='2020-02-05',targets=['postgres','clickhouse'],download_workers=1))
    wf.attach_confirmed_events(item['id'],[
        event_row('000001.SZ','listing_paused','2020-01-30','2020-02-04',
                  basis='accepted_baseline',payload={'code':'000001.SZ'}),
        event_row('000001.SZ','listing_resumed','2020-02-04',
                  basis='accepted_baseline',payload={'code':'000001.SZ'})])
    months={}
    for month in ('2020-01','2020-02'):
        body=dict(month=month,rows=[],downloaded_at='2026-12-09T00:00:00+00:00',
                  archive_sha='a'*64,partition_sha256='b'*64)
        months[month]={**body,'sha256':digest(body)}
    manifest=dict(start_date='2020-01-30',end_date='2020-02-05',months=months)
    manifest['sha256']=digest(manifest)
    wf.attach_frozen_suspensions(item['id'],manifest)
    result=Pipeline(service).run(item['id'])
    assert result['status']=='completed'
    for target in stores:
        values={str(r['trade_date']):r['is_tradable'] for r in physical[target].values()}
        assert values=={'2020-01-30':0,'2020-01-31':0,'2020-02-03':0,'2020-02-04':1,'2020-02-05':-1}


def test_every_month_since_2005_has_exact_open_day_projection_and_bounded_evidence():
    from datetime import date,timedelta
    from betalens_db_manager.trade_status_workflow import months
    from betalens_db_manager.trade_status_rules import month_bounds
    from betalens_db_manager.trade_status_projection import daily_rows
    wf=TradeStatusWorkflow(None); seed={}; previous_day='2004-12-31'
    checked=[]
    for month in months('2005-01-01','2026-12-09'):
        lo,hi=month_bounds(month); day=date.fromisoformat(lo); calendar={}; days=[]
        while day.isoformat()<hi:
            opened=day.weekday()<5
            calendar[day.isoformat()]={'is_open':int(opened),'previous_trade_date':previous_day}
            if opened:days.append(day.isoformat());previous_day=day.isoformat()
            day+=timedelta(days=1)
        data=observations(start_date=lo,end_date=(date.fromisoformat(hi)-timedelta(days=1)).isoformat(),
            lifecycle={'000001.SZ':{'list_date':'1991-04-03','delist_date':None}},
            calendar={'SZSE':calendar},event_days={'__market__':days},quote_days={'__market__':days},
            events=[event_row('000001.SZ','S',days[0])] if month=='2005-01' else [])
        events,states=wf.compile_month(month,data,None,[],seed)
        validate_scopes('trade_status',[states]);validate_scopes('trading_events',[events])
        actual=list(daily_rows(states,{'revision_id':'test','import_task_id':'test','ingested_at':'2026-12-10T00:00:00+00:00'}))
        assert [r['trade_date'] for r in actual]==days
        assert {r['is_tradable'] for r in actual}=={0}
        assert all(lo<=r['valid_from']<r['valid_to']<=hi for r in states['rows'])
        assert set(states['evidence']['observations']['calendar']['SZSE'])==set(calendar)
        seed={'000001.SZ':{**states['rows'][-1],'trade_date':days[-1]}}
        checked.append(month)
    assert len(checked)==264


def source_bundles():
    result=[dict(endpoint='stock_basic',parameters={'list_status':status},rows=[],complete=True,
                 archive_sha=['raw'],downloaded_at='2026-12-09T00:00:00+00:00') for status in ('L','D','P','G','UN')]
    result.append({**result[0],'endpoint':'bse_mapping','parameters':{}})
    for exchange in ('SSE','SZSE'):
        result.append({**result[0],'endpoint':'trade_cal',
            'parameters':{'exchange':exchange,'start_date':'20200102','end_date':'20200103'},
            'rows':[dict(exchange=exchange,cal_date=day,is_open=1,pretrade_date=previous)
                    for day,previous in [('20200102','20191231'),('20200103','20200102')]]})
    return result


@pytest.mark.parametrize('damage',['missing_exchange','missing_day','duplicate_day','wrong_exchange'])
def test_normalizer_rejects_calendar_boundary_holes(damage):
    bundles=source_bundles()
    if damage=='missing_exchange':bundles.pop()
    elif damage=='missing_day':bundles[-1]['rows'].pop()
    elif damage=='duplicate_day':bundles[-1]['rows'].append(bundles[-1]['rows'][0])
    else:bundles[-1]['rows'][0]['exchange']='SSE'
    with pytest.raises(ValueError,match='日历'):
        normalize_bundles(dict(start_date='2020-01-02',end_date='2020-01-03',codes=[]),bundles)


@pytest.mark.parametrize('endpoint',['daily','suspend_d'])
def test_normalizer_rejects_source_rows_outside_requested_day(endpoint):
    bundles=source_bundles()
    bundles.append({**bundles[0],'endpoint':endpoint,'parameters':{'trade_date':'20200102'},
                    'rows':[dict(ts_code='000001.SZ',trade_date='20200103',suspend_type='S',close=1,vol=1)]})
    with pytest.raises(ValueError,match='超出请求范围'):
        normalize_bundles(dict(start_date='2020-01-02',end_date='2020-01-03',codes=[]),bundles)


def test_http_query_reads_only_needed_months_and_keeps_pagination(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from betalens_db_manager.api import create_app
    from betalens_db_manager.trade_status_rules import scope_id
    import betalens_db_manager.reference_storage as storage
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    called=[]
    def snapshot(self,*,scope_ids):
        called.append(scope_ids)
        return {'rows':[dict(module='trade_status',security_code='000001.SZ',valid_from='2020-02-03',
            valid_to='2020-02-04',record_id=str(i),is_tradable=0) for i in range(5)]}
    monkeypatch.setattr(storage.ReferenceStore,'snapshot',snapshot)
    with TestClient(create_app(service)) as client:
        path='/api/query/stock_trade_status_intervals_versions?start=2020-02-03&end=2020-02-03&limit=2'
        first=client.get(path);assert first.status_code==200
        assert [r['record_id'] for r in first.json()['rows']]==['0','1']
        assert first.json()['next']=='2'
        last=client.get(path+'&after=4').json()
        assert [r['record_id'] for r in last['rows']]==['4'] and last['next'] is None
    assert called==[[scope_id('trade_status','2020-02')]]*2


def test_interruption_after_first_month_reuses_frozen_next_month_without_download(tmp_path,monkeypatch):
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'),source=HistorySource())
    stores,physical=memory_targets(service,monkeypatch)
    item=service.plan(dict(tables=['trade_status_daily'],start_date='2020-01-30',
        end_date='2020-02-05',download_workers=1))
    original=TradeStatusWorkflow.publish_month; interrupted=[]
    def once(self,job,month,observed):
        if month=='2020-02' and not interrupted:
            interrupted.append(month);raise InterruptedError('simulated stop after frozen observations')
        return original(self,job,month,observed)
    monkeypatch.setattr(TradeStatusWorkflow,'publish_month',once)
    with pytest.raises(InterruptedError):Pipeline(service).run(item['id'])
    calls=len(service.source.calls)
    assert service.state.job(item['id'],metadata_only=True)['status']=='interrupted'
    assert all(len(rows)==2 for rows in physical.values())
    assert Pipeline(service).run(item['id'])['status']=='completed'
    assert len(service.source.calls)==calls
    assert all(len(rows)==5 for rows in physical.values())


def test_retry_does_not_trust_acknowledged_projection_after_target_changes(tmp_path,monkeypatch):
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    _,physical=memory_targets(service,monkeypatch)
    item=service.plan(dict(tables=['trade_status_daily'],start_date='2020-01-02',end_date='2020-01-03'))
    wf=TradeStatusWorkflow(service);wf.publish_month(item['id'],'2020-01',observations())
    key=next(iter(physical['postgres']))
    physical['postgres'][key]={**physical['postgres'][key],'is_tradable':1}
    with pytest.raises(ValueError,match='未全部完成'):
        wf.publish_month(item['id'],'2020-01',observations())
    assert physical['postgres'][key]['is_tradable']==1
