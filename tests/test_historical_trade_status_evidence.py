from copy import deepcopy
from datetime import date, timedelta
import pytest

from betalens_db_manager.trade_status_rules import (historical_context_event, event_row,
    compile_security, decide, validate_scopes)
from betalens_db_manager.historical_identity import validate_routes, route_records, adjusted_quotes, route_observations


LIFE = dict(list_date='2000-01-01', delist_date=None)
COMPLETE = dict(calendar=True, events=True, quotes=True)


def context():
    cal = {}; cover = {}; previous = '2004-12-29'; cursor = date(2004, 12, 30)
    while cursor <= date(2005, 1, 4):
        day = str(cursor); opened = cursor.weekday() < 5 and day != '2005-01-03'
        cal[day] = dict(is_open=int(opened), previous_trade_date=previous)
        cover[day] = dict(COMPLETE)
        if opened: previous = day
        cursor += timedelta(days=1)
    return dict(code='000001.SZ', life=dict(LIFE), calendar=cal,
        events=[dict(security_code='000001.SZ', event_type='S', valid_from='2004-12-30')],
        quotes={}, coverage=cover, receipts=[dict(sha256='a'*64)])


def test_validated_context_outputs_only_since_boundary_and_carries():
    packet = context(); event = historical_context_event(**packet)
    assert event['valid_from'] == '2005-01-01'
    assert event['confirmation_basis'] == 'validated_historical_context'
    days = ['2005-01-04', '2005-01-05', '2005-01-06']
    coverage = {day:dict(COMPLETE, previous_trade_date='2004-12-31' if i == 0 else days[i-1])
                for i,day in enumerate(days)}
    _, daily = compile_security('000001.SZ', days, LIFE, [event],
        {days[-1]:dict(close=1,volume=1)}, coverage)
    assert [r['is_tradable'] for r in daily] == [0,0,1]
    assert [r['trade_date'] for r in daily] == days
    assert daily[1]['anchor_date'] == '2005-01-01'


@pytest.mark.parametrize('damage', ['closed_hole','open_hole','coverage','chain','R','trade',
                                    'closed_trade','market_open','delisted','unlisted',
                                    'missing_source','other_security','no_anchor'])
def test_unproven_boundary_context_is_rejected(damage):
    packet = context()
    if damage == 'closed_hole': del packet['calendar']['2005-01-01']
    elif damage == 'open_hole': del packet['calendar']['2004-12-31']
    elif damage == 'coverage': packet['coverage']['2004-12-31']['quotes'] = False
    elif damage == 'chain': packet['calendar']['2005-01-04']['previous_trade_date']='2004-12-30'
    elif damage == 'R': packet['events'].append(dict(security_code='000001.SZ',event_type='R',valid_from='2004-12-31'))
    elif damage == 'trade': packet['quotes']['2004-12-31']=dict(close=1,volume=1)
    elif damage == 'closed_trade': packet['quotes']['2005-01-01']=dict(close=1,volume=1)
    elif damage == 'market_open': packet['events'].append(dict(security_code='000001.SZ',event_type='market_open',valid_from='2004-12-31'))
    elif damage == 'delisted': packet['life']['delist_date']='2005-01-04'
    elif damage == 'unlisted': packet['life']['list_date']='2004-12-31'
    elif damage == 'missing_source': packet['receipts']=[]
    elif damage == 'other_security': packet['events'][0]['security_code']='000002.SZ'
    else: packet['events']=[]
    with pytest.raises(ValueError): historical_context_event(**packet)


def adjudicated():
    restart=event_row('688766.SH','R','2025-11-26',source_record_hash='raw-restart')
    correction={k:restart[k] for k in ('security_code','event_type','valid_from','source_record_hash')}
    restriction=event_row('688766.SH','suspension','2025-11-25','2025-12-09',
        basis='verified_official_announcement',payload=dict(documents=['verified-pdf'],supersedes=[correction]))
    return restart,restriction


def test_official_adjudication_is_exact_and_does_not_override_real_trade():
    restart,restriction=adjudicated()
    original=deepcopy(restart)
    assert decide('2025-11-26',LIFE,[restart,restriction],{},COMPLETE)['is_tradable']==0
    assert restart==original
    other={**restart,'source_record_hash':'different'}
    assert decide('2025-11-26',LIFE,[other,restriction],{},COMPLETE)['is_tradable'] is None
    assert decide('2025-11-26',LIFE,[restart,restriction],dict(close=1,volume=1),COMPLETE)['is_tradable'] is None
    assert decide('2025-12-09',LIFE,[],dict(close=1,volume=1),COMPLETE)['is_tradable']==1


@pytest.mark.parametrize('damage',['basis','document','security','date','kind'])
def test_adjudication_cannot_blanket_suppress_source(damage):
    import json
    restart,restriction=adjudicated(); payload=json.loads(restriction['event_payload'])
    if damage=='basis':restriction['confirmation_basis']='accepted_baseline'
    elif damage=='document':payload['documents']=[]
    elif damage=='security':payload['supersedes'][0]['security_code']='000001.SZ'
    elif damage=='date':payload['supersedes'][0]['valid_from']='2025-12-09'
    else:payload['supersedes'][0]['event_type']='S'
    restriction['event_payload']=json.dumps(payload)
    with pytest.raises(ValueError):decide('2025-11-26',LIFE,[restart,restriction],{},COMPLETE)


def test_explicit_open_market_zero_turnover_is_not_a_fabricated_quote_or_anchor():
    event=event_row('000803.SZ','market_open','2005-12-06',basis='verified_market_observation',
        payload=dict(turnover=0,documents=['contemporaneous-firsthand-report']))
    result=decide('2005-12-06',LIFE,[event],{},COMPLETE)
    assert result['is_tradable']==1 and not result['continuation_eligible']
    assert result['reason']=='confirmed_market_open_zero_turnover'
    assert decide('2005-12-07',LIFE,[],{},COMPLETE,result)['is_tradable'] is None
    assert decide('2005-12-06',LIFE,[event,{'event_type':'S'}],{},COMPLETE)['is_tradable'] is None
    assert decide('2005-12-06',LIFE,[event],{},{**COMPLETE,'events':False})['is_tradable'] is None
    event['confirmation_basis']='unsupported_assumption'
    with pytest.raises(ValueError): decide('2005-12-06',LIFE,[event],{},COMPLETE)


def routes():
    return [dict(source_code='600018.SH',security_code=code,valid_from=lo,valid_to=hi,
                 adjustment_segment=segment,documents=['verified-listing-notice'])
            for code,lo,hi,segment in [('T600018.SH','2000-07-19','2006-10-20','old'),
                                       ('600018.SH','2006-10-26',None,'new')]]


def test_price_event_and_factor_ownership_share_effective_boundaries():
    for row in (dict(close=16.37),dict(adj_factor=12.0),dict(suspend_type='S')):
        got=route_records([dict(ts_code='600018.SH',trade_date='20060925',**row)],routes())[0]
        assert got['security_code']=='T600018.SH' and got['source_code']=='600018.SH'
        assert got['source_record']['ts_code']=='600018.SH'
    assert route_records([dict(ts_code='600018.SH',trade_date='20061026')],routes())[0]['security_code']=='600018.SH'
    for day in ('20061020','20061025'):
        with pytest.raises(ValueError):route_records([dict(ts_code='600018.SH',trade_date=day)],routes())
    bad=routes();bad[1]['valid_from']='2006-10-19'
    with pytest.raises(ValueError):validate_routes(bad)
    intraday=route_records([dict(ts_code='600018.SH',trade_date='20060925',suspend_type='S',
                                suspend_timing=timing) for timing in ('09:30-10:30','13:00-14:00')],routes())
    assert len(intraday)==2 and {r['security_code'] for r in intraday}=={'T600018.SH'}


def test_adjustments_are_segment_local_even_if_vendor_factors_are_connected():
    quotes=route_records([dict(ts_code='600018.SH',trade_date=day,close=price)
        for day,price in [('20060922',16),('20060925',16.37),('20061026',3.79)]],routes())
    factors=route_records([dict(ts_code='600018.SH',trade_date=day,adj_factor=factor)
        for day,factor in [('20060922',20),('20060925',20),('20061026',90)]],routes())
    got=adjusted_quotes(quotes,factors)
    assert {r['security_code']:r['normalization_factor'] for r in got}=={'600018.SH':'90','T600018.SH':'20'}
    assert [float(r['adjusted_close']) for r in got if r['security_code']=='T600018.SH']==[16,16.37]
    with pytest.raises(ValueError):adjusted_quotes(quotes,factors[1:])


def test_bounded_projection_preserves_peer_rows_and_rollback_restores_changes(tmp_path, monkeypatch):
    from betalens_db_manager.config import Settings
    from betalens_db_manager.manager import DatabaseManagerService
    from betalens_db_manager.trade_status_workflow import TradeStatusWorkflow
    from test_trade_status_workflow import observations, memory_targets
    service=DatabaseManagerService(Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config'))
    stores,physical=memory_targets(service,monkeypatch);wf=TradeStatusWorkflow(service)
    life={c:dict(LIFE) for c in ('000001.SZ','000002.SZ')}
    initial=wf.plan(dict(tables=['trade_status_daily'],start_date='2020-01-02',end_date='2020-01-03'))
    wf.publish_month(initial['id'],'2020-01',observations(lifecycle=life,requested_codes=list(life),
        real_trades={'000002.SZ':['2020-01-02','2020-01-03']}))
    before=deepcopy(physical)
    repair=wf.plan(dict(tables=['trade_status_daily'],codes=['000001.SZ'],
                       start_date='2020-01-02',end_date='2020-01-03'))
    result=wf.publish_month(repair['id'],'2020-01',observations(events=[],
        real_trades={'000001.SZ':['2020-01-02','2020-01-03']}))
    for target in stores:
        for key,row in physical[target].items():
            if row['security_code']=='000002.SZ':assert row==before[target][key]
            else:assert row['is_tradable']==1
        projected=service.state.ledger_get('trade_status_month_result',repair['id']+':'+target+':2020-01')
        assert projected['rows']==2
    assert wf.rollback(repair['id'])['status']=='rolled_back'
    assert physical==before


def test_ordinary_refresh_reuses_ownership_and_rejects_virtual_only_source_query():
    from test_trade_status_workflow import observations
    data=observations(start_date='2006-09-25',end_date='2006-09-25',
        requested_codes=['T600018.SH'],calendar={'SSE':{'2006-09-25':dict(is_open=1)}},
        event_days={'__market__':['2006-09-25']},quote_days={'__market__':['2006-09-25']},
        real_trades={'600018.SH':['2006-09-25']},
        events=[event_row('600018.SH','S','2006-09-25',payload={'ts_code':'600018.SH'})])
    got=route_observations(data,routes())
    assert got['real_trades']['T600018.SH']==['2006-09-25']
    assert got['events'][0]['security_code']=='T600018.SH'
    assert data['events'][0]['security_code']=='600018.SH'
    assert '600018.SH' in got['events'][0]['event_payload']
    virtual=deepcopy(data);virtual['quote_days']={'T600018.SH':['2006-09-25']}
    with pytest.raises(ValueError,match='实际源代码'):route_observations(virtual,routes())
