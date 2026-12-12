from copy import deepcopy
import json
import pytest

from betalens_db_manager.trade_status_rules import scope, RULE_VERSION
from betalens_db_manager.reference_contracts import MODULE_TABLE
from test_reference_storage import MemoryStore, revision


def history():
    class Store(MemoryStore):
        calls=[]
        def _verify(self,rid,*args,**kwargs):
            self.calls.append(rid)
            return super()._verify(rid,*args,**kwargs)
    store=Store();store.calls=[]
    row=dict(security_code='000001.SZ',valid_from='2005-01-04',valid_to='2005-01-05',
        is_tradable=None,reason='no_trade_without_anchor',continuation_eligible=0,
        rule_version=RULE_VERSION,input_digest='input',source_endpoint='governed_trade_status')
    scoped=scope('trade_status','2005-01',[row],{'open_days':{'000001.SZ':['2005-01-04']}})
    for i in range(3):
        item=deepcopy(scoped);item['rows'][0].update(is_tradable=i-1,reason='revision-'+str(i))
        store.stage(revision('r'+str(i),'trade_status'),[item])
        store.publish('r'+str(i),{scoped['scope_id']:'r'+str(i-1) if i else None})
    store.calls.clear();return store,scoped['scope_id']


def test_latest_month_fully_verifies_only_selected_revision_and_audit_is_exhaustive():
    store,sid=history()
    got=store.snapshot(scope_ids=[sid])
    assert got['heads']=={sid:'r2'} and got['rows'][0]['is_tradable']==1
    assert store.calls==['r2']
    store.calls.clear();audit=store.snapshot(audit=True,scope_ids=[sid])
    assert set(store.calls)=={'r0','r1','r2'} and len(audit['rows'])==3


@pytest.mark.parametrize('damage',['row','scope','credential','revoke','two_bad_heads'])
def test_bad_current_revision_is_never_exposed_and_fallback_is_fully_verified(damage):
    store,sid=history()
    if damage in {'row','two_bad_heads'}:
        for row in store.tables[MODULE_TABLE['trade_status']]:
            if row['revision_id']=='r2' or damage=='two_bad_heads' and row['revision_id']=='r1':
                row['reason']='corrupted'
    elif damage=='scope':
        for row in store.tables['reference_scope']:
            if row['revision_id']=='r2':
                value=json.loads(row['payload']);value['evidence']['injected']=True
                row['payload']=json.dumps(value)
    elif damage=='credential':
        for row in store.tables['reference_publication_event']:
            if row['revision_id']=='r2':
                value=json.loads(row['payload']);value['revision_hash']='bad'
                row['payload']=json.dumps(value)
    else:store.revoke('r2','rollback')
    store.calls.clear();got=store.snapshot(scope_ids=[sid])
    expected='r0' if damage=='two_bad_heads' else 'r1'
    assert got['heads']=={sid:expected}
    assert expected in store.calls
    if damage=='revoke':assert 'r2' not in store.calls
    else:assert 'r2' in store.calls and 'r2' in got['invalid_revision_ids']


def test_new_current_snapshot_does_not_depend_on_old_business_rows():
    store,sid=history()
    for row in store.tables[MODULE_TABLE['trade_status']]:
        if row['revision_id']=='r0':row['reason']='corrupted obsolete row'
    assert store.snapshot(scope_ids=[sid])['heads']=={sid:'r2'}
    assert store.calls==['r2']
    assert 'r0' in store.snapshot(audit=True,scope_ids=[sid])['invalid_revision_ids']
