from copy import deepcopy
import pytest

from betalens_db_manager.trade_status_rules import (decide, compile_security, event_row,
    scope, validate_scopes, MIN_DATE, RULE_VERSION)
from test_reference_storage import MemoryStore, revision

LIFE = {'list_date':'2000-01-01','delist_date':'2020-01-10'}
COMPLETE = dict(calendar=True, events=True, quotes=True)


def test_lifecycle_wins_on_delist_day_and_before_listing():
    for day, reason in [('2005-01-03','before_listing'),('2020-01-10','delisted')]:
        life={**LIFE,'list_date':'2006-01-01'}
        got=decide(day,life,[{'event_type':'S'}],{},COMPLETE)
        assert (got['is_tradable'],got['reason']) == (-1,reason)


def test_s_with_trade_is_daily_block_but_cannot_anchor():
    result=decide('2020-01-02',LIFE,[{'event_type':'S','raw_timing':'10:00-11:00'}],
                  {'close':1,'volume':2},COMPLETE)
    assert result['is_tradable']==0 and not result['continuation_eligible']
    assert decide('2020-01-03',LIFE,[],{},COMPLETE,result)['is_tradable'] is None


@pytest.mark.parametrize('boundary', ['R','trade','listing_resumed','delist'])
def test_continuation_stops_before_boundary_and_evaluates_day(boundary):
    days=['2020-01-02','2020-01-03','2020-01-06','2020-01-07']
    coverage={day:{**COMPLETE,'previous_trade_date':days[i-1] if i else '2019-12-31'} for i,day in enumerate(days)}
    events=[event_row('000001.SZ','S',days[0])]
    quotes={}
    life=deepcopy(LIFE)
    if boundary=='trade':quotes[days[2]]={'close':10,'volume':100}
    elif boundary=='delist':life['delist_date']=days[2]
    else:events.append(event_row('000001.SZ',boundary,days[2]))
    intervals,daily=compile_security('000001.SZ',days,life,events,quotes,coverage)
    assert [r['is_tradable'] for r in daily[:2]]==[0,0]
    assert daily[2]['is_tradable']==({'trade':1,'delist':-1}.get(boundary))
    assert not daily[2]['continuation_eligible']
    assert intervals[0]['valid_to']==days[1]  # source S and continuation have different reasons


def test_missing_coverage_breaks_chain_and_s_r_does_not_carry():
    anchor=decide('2020-01-02',LIFE,[{'event_type':'S'}],{},COMPLETE)
    for missing in ('events','quotes','calendar'):
        got=decide('2020-01-03',LIFE,[],{},{**COMPLETE,missing:False},anchor)
        assert got['is_tradable'] is None and not got['continuation_eligible']
    got=decide('2020-01-03',LIFE,[{'event_type':'S'},{'event_type':'R'}],{},COMPLETE,anchor)
    assert got['is_tradable']==0 and not got['continuation_eligible']


def test_normal_requires_finite_positive_close_volume_and_complete_queries():
    for close,volume in [(None,1),(1,0),('NaN',1),('Infinity',2),(-1,1)]:
        assert decide('2020-01-02',LIFE,[],dict(close=close,volume=volume),COMPLETE)['is_tradable'] is None
    assert decide('2020-01-02',LIFE,[],dict(close=1,volume=1),COMPLETE)['is_tradable']==1


def test_no_cross_gap_or_pre_2005_anchor():
    seed={'trade_date':'2004-12-31','is_tradable':0,'continuation_eligible':1,'anchor_date':'2004-12-01'}
    _,daily=compile_security('000001.SZ',['2005-01-04'],LIFE,[],{},
        {'2005-01-04':{**COMPLETE,'previous_trade_date':'2004-12-31'}},seed=seed)
    assert daily[0]['is_tradable'] is None
    with pytest.raises(ValueError):compile_security('x',['2004-12-31'],LIFE,[],{},{})


def test_null_intervals_are_publishable_facts_and_revoke_restores_previous():
    store=MemoryStore()
    row=dict(security_code='000001.SZ',valid_from='2020-01-02',valid_to='2020-01-03',
             is_tradable=None,reason='no_trade_without_anchor',continuation_eligible=0,
             rule_version=RULE_VERSION,input_digest='input',source_endpoint='governed_trade_status')
    first=scope('trade_status','2020-01',[row],{'open_days':{'000001.SZ':['2020-01-02']}})
    store.stage(revision('old','trade_status'),[first])
    assert not store.snapshot(scope_ids=[first['scope_id']])['rows']
    store.publish('old',{first['scope_id']:None})
    newer=deepcopy(first);newer['rows'][0].update(is_tradable=1,reason='observed_trade')
    store.stage(revision('new','trade_status'),[newer]);store.publish('new',{first['scope_id']:'old'})
    assert store.snapshot(scope_ids=[first['scope_id']])['rows'][0]['is_tradable']==1
    store.revoke('new','rollback')
    assert store.snapshot(scope_ids=[first['scope_id']])['rows'][0]['is_tradable'] is None
    for bad in ('hole','overlap'):
        broken=deepcopy(first)
        if bad=='hole':broken['rows']=[]
        else:broken['rows']*=2
        with pytest.raises(ValueError):validate_scopes('trade_status',[broken])


@pytest.mark.parametrize('damage',['absent_evidence','extra_security','duplicate_day','out_of_month',
                                   'unsorted_days','empty_days','holiday_interval','after_month'])
def test_monthly_coverage_rejects_missing_or_extraneous_boundaries(damage):
    row=dict(security_code='000001.SZ',valid_from='2020-02-03',valid_to='2020-02-05',
             is_tradable=None,reason='no_trade_without_anchor',continuation_eligible=0,
             rule_version=RULE_VERSION,input_digest='input')
    item=scope('trade_status','2020-02',[row],{'open_days':{'000001.SZ':['2020-02-03','2020-02-04']}})
    if damage=='absent_evidence':item['evidence']={}
    elif damage=='extra_security':item['rows'].append({**row,'security_code':'000002.SZ'})
    elif damage=='duplicate_day':item['evidence']['open_days']['000001.SZ']*=2
    elif damage=='out_of_month':item['evidence']['open_days']['000001.SZ']=['2020-03-02']
    elif damage=='unsorted_days':item['evidence']['open_days']['000001.SZ'].reverse()
    elif damage=='empty_days':item['evidence']['open_days']['000001.SZ']=[]
    elif damage=='holiday_interval':item['rows'].append({**row,'valid_from':'2020-02-08','valid_to':'2020-02-09'})
    else:item['rows'][0]['valid_to']='2020-03-02'
    with pytest.raises(ValueError):validate_scopes('trade_status',[item])


def test_explicit_empty_holiday_month_and_leap_day_are_valid():
    validate_scopes('trade_status',[scope('trade_status','2020-02',[],{'open_days':{'000001.SZ':[]}})])
    row=dict(security_code='000001.SZ',valid_from='2016-02-29',valid_to='2016-03-01',
             is_tradable=1,reason='observed_trade',rule_version=RULE_VERSION)
    validate_scopes('trade_status',[scope('trade_status','2016-02',[row],
        {'open_days':{'000001.SZ':['2016-02-29']}})])
