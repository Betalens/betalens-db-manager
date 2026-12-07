"""Synthetic exports exercise lossless parsing and the real audited file pipeline."""
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

import pytest
from fastapi.testclient import TestClient
from openpyxl import Workbook

from betalens_db_manager import analyst_excel as excel
from betalens_db_manager.analyst_files import preview, create_task, download, verify, build_rows
from betalens_db_manager.api import create_app
from betalens_db_manager.canonical import registry_context
from betalens_db_manager.pipeline import Pipeline, _normalize_child
from betalens_db_manager.pipeline_cache import read_rows
from test_manager import manager, live_manager


def workbook(path, *, numeric='0.0000577936025902843', formula=False, bad_header=False):
    book = Workbook()
    for index, name in enumerate(('2026H1', '2026H2')):
        sheet = book.active if index == 0 else book.create_sheet()
        sheet.title = name
        for row in [('数据集名称','机构预测大全'),('报告期','2026'),
                    ('开始日期','20260101' if index == 0 else '20260701'),
                    ('结束日期','20260630' if index == 0 else '20261230'),
                    ('板块ID','all'),('板块名称','全部A股'),('机构名称','全部')]:sheet.append(row)
        header = list(excel.HEADERS)
        if bad_header:header[-1] = 'unexpected'
        sheet.append(header);sheet.append(excel.LABELS)
        row = {k:None for k in excel.HEADERS}
        row.update(wind_code='000001.SZ',sec_name='平安银行',organization='****',researcher='****',
                   last_rating='1_买入',last_rating_date=datetime(2026,1 if index == 0 else 7,3),
                   eps_date='2026-01-03 00:00:00' if index == 0 else '2026-07-03 00:00:00',
                   eps_ye=-1.2, peg_y=numeric, roe_ye=-139944.5, close=12.23)
        if formula:row['eps_ye']='=1+2'
        sheet.append([row[k] for k in excel.HEADERS]);sheet.append([row[k] for k in excel.HEADERS])
        row['eps_ye']=2.3;sheet.append([row[k] for k in excel.HEADERS])
        sheet.cell(16,1).value=None
    book.save(path);book.close()
    # A real numeric XML value with 19 decimal places, rather than a Python float.
    with ZipFile(path) as z:members={n:z.read(n) for n in z.namelist()}
    for name, raw in members.items():
        if name.startswith('xl/worksheets/'):
            members[name]=raw.replace(('<c r="T10" t="inlineStr"><is><t>'+numeric+'</t></is></c>').encode(),
                                      ('<c r="T10" t="n"><v>'+numeric+'</v></c>').encode())
    with ZipFile(path,'w',compression=ZIP_DEFLATED) as z:
        for name,raw in members.items():z.writestr(name,raw)
    return path


def prepare(service, path):
    excel.register(service)
    report=preview(service,{'paths':[str(path)]})
    with registry_context(service.registry):task=create_task(service,report['token'],defer=False)
    return report,task


def test_lossless_dates_duplicates_and_source_row_identity(tmp_path):
    service=manager(tmp_path);path=workbook(tmp_path/'source.xlsx')
    report,task=prepare(service,path)
    assert report['rows']==6 and report['sheet_count']==2 and report['unique_codes']==1
    assert report['quality']['identity_masked']==6
    assert report['quality']['candidate_key_conflict']==2
    assert report['files'][0]['sheets'][0]['observed_start']=='2026-01-03' or str(report['files'][0]['sheets'][0]['observed_start'])=='2026-01-03'
    with registry_context(service.registry):
        download(service,task['id']);item=service.state.job(task['id']);verify(service,item)
        rows,rejected=build_rows(service,item)
    detail=rows[excel.RECORD]
    assert not rejected and len(detail)==6 and len({r['record_id'] for r in detail})==6
    assert detail[0]['peg_y']==Decimal('0.0000577936025902843')
    assert [r['excel_row_no'] for r in detail]==[10,11,12,10,11,12]
    assert detail[0]['source_name']=='wind' and detail[0]['source_id']==excel.SOURCE
    assert detail[0]['available_at'] is None
    assert all(r['event_date']==r['eps_date']==r['last_rating_date'] for r in detail)
    assert all(r['forecast_year']==2026 for r in detail)
    original=Path(service.state.ledger_rows('analyst_source')[0]['source_path'])
    assert 'source-library' in original.parts and original.read_bytes()==path.read_bytes()
    normalized=_normalize_child(service.settings,task['id'])
    assert normalized['rejected']==0 and normalized['normalization_chunks']==2
    assert sum(r['rows'] for r in normalized['tables'][excel.RECORD])==6


@pytest.mark.parametrize('kind',['header','formula','number','date'])
def test_bad_input_is_blocking(tmp_path,kind):
    service=manager(tmp_path)
    path=workbook(tmp_path/'bad.xlsx',formula=kind=='formula',bad_header=kind=='header',numeric='NaN' if kind=='number' else '0.1')
    if kind=='date':
        from openpyxl import load_workbook
        book=load_workbook(path);book.active['N10']='invalid-date';book.save(path)
    with pytest.raises(ValueError):preview(service,{'paths':[str(path)]})


def test_preview_token_source_change_and_cache_tampering(tmp_path):
    service=manager(tmp_path);path=workbook(tmp_path/'source.xlsx')
    report,task=prepare(service,path)
    path.write_bytes(path.read_bytes()+b'changed')
    with pytest.raises(ValueError,match='源文件已变化'):
        with registry_context(service.registry):create_task(service,report['token'],defer=False)
    with pytest.raises(ValueError,match='归档期间'):
        download(service,task['id'])


def test_api_schema_registration_and_batch_compatibility(tmp_path):
    service=manager(tmp_path);path=workbook(tmp_path/'source.xlsx');excel.register(service)
    with TestClient(create_app(service)) as client:
        report=client.post('/api/files/preview',json={'paths':[str(path)]}).json()
        assert report['rows']==6
        created=client.post('/api/files',json={'preview_token':report['token']})
        assert created.status_code==200,created.text
        assert not created.json()['plan']['request']['auto_commit']
        assert created.json()['plan']['revision']=='analyst-excel-v1'
        assert client.get('/api/query/market_daily_raw?export_id=invalid').status_code==409
        download(service,created.json()['id'])
        sample=client.get('/api/jobs/'+created.json()['id']+'/source-preview?limit=2')
        assert sample.status_code==200,sample.text
        assert len(sample.json()['rows'])==2 and sample.json()['rows'][0]['excel_row_no']==10


@pytest.mark.parametrize('damage',['original','slice','metadata','definition','proof'])
def test_archived_evidence_and_definition_changes_are_blocking(tmp_path,damage):
    from betalens_db_manager.util import atomic_json
    s=manager(tmp_path);path=workbook(tmp_path/'source.xlsx');_,task=prepare(s,path)
    download(s,task['id']);item=s.state.job(task['id']);verify(s,item)
    part=item['slices'][0]
    if damage=='definition':
        value=s.registry.get(excel.RECORD);value['description']+=' changed';s.registry.save(value)
    elif damage=='proof':
        proof=s.state.ledger_get('file_ingestion',task['id']);proof['parts']+=1
        s.state.ledger_put('file_ingestion',task['id'],proof)
    elif damage=='metadata':
        meta=Path(part['archive']).with_suffix('.meta.json')
        import json
        value=json.loads(meta.read_text());value['fetched_at']='2000-01-01T00:00:00+00:00';atomic_json(meta,value)
    else:
        damaged=Path(s.state.ledger_rows('analyst_source')[0]['source_path']) if damage=='original' else Path(part['archive'])
        damaged.write_bytes(b'{}')
    with pytest.raises((ValueError,OSError)):verify(s,item)


def test_cross_file_overlap_and_renamed_original(tmp_path):
    s=manager(tmp_path);path=workbook(tmp_path/'first.xlsx');_,task=prepare(s,path);download(s,task['id'])
    copied=tmp_path/'renamed.xlsx';copied.write_bytes(path.read_bytes())
    report,second=prepare(s,copied);assert report['files'][0]['previously_archived']
    download(s,second['id'])
    with registry_context(s.registry):rows,_=build_rows(s,s.state.job(second['id']))
    assert {r['file_name'] for r in rows[excel.EXPORT]}=={'first.xlsx'}
    other=tmp_path/'new_batch.xlsx';other.write_bytes(path.read_bytes()+b'new export')
    report=preview(s,{'paths':[str(path),str(other)]})
    assert sum(report['files'][1]['overlap_with_earlier_files'].values())==6
    assert report['rows']==12


def test_contract_changed_after_preview_is_blocking(tmp_path):
    s=manager(tmp_path);path=workbook(tmp_path/'first.xlsx');report,_=prepare(s,path)
    value=s.registry.get(excel.RECORD);value['description']+=' changed';s.registry.save(value)
    with pytest.raises(ValueError,match='表定义已变化'):
        create_task(s,report['token'],defer=False)


def test_two_targets_reimport_new_batch_and_rollback(live_manager,tmp_path):
    s=live_manager;path=workbook(tmp_path/'source.xlsx');report,task=prepare(s,path)
    with registry_context(s.registry):
        for name in (excel.EXPORT,excel.RECORD):
            result=s.schema.apply(s.schema.plan(name)['token']);assert result['status']=='completed',result
    assert Pipeline(s).run(task['id'])['status']=='ready_to_commit'
    with registry_context(s.registry):
        assert not s.pg.query(excel.RECORD)['rows'] and not s.ch.query(excel.RECORD)['rows']
    result=Pipeline(s).commit(task['id']);assert result['status']=='completed',result.get('error')
    with registry_context(s.registry):
        for db in (s.pg,s.ch):
            rows=db.query(excel.RECORD)['rows'];assert len(rows)==6
            assert rows[0]['peg_y']==Decimal('0.0000577936025902843')
            assert len(db.query(excel.RECORD,filters={'sheet_name':'2026H1','forecast_year':2026})['rows'])==3
            assert len(db.query(excel.EXPORT)['rows'])==2
    _,second=prepare(s,path)
    assert Pipeline(s).run(second['id'])['status']=='ready_to_commit'
    repeat=Pipeline(s).commit(second['id']);assert repeat['status']=='completed',repeat.get('error')
    assert all(r['result']['applied']==0 for r in repeat['pipeline']['receipts'])
    other=workbook(tmp_path/'different.xlsx',numeric='0.0000906134045113086')
    _,third=prepare(s,other)
    Pipeline(s).run(third['id']);assert Pipeline(s).commit(third['id'])['status']=='completed'
    with registry_context(s.registry):assert len(s.pg.query(excel.RECORD)['rows'])==12
    assert Pipeline(s).rollback(third['id'])['status']=='rolled_back'
    with registry_context(s.registry):assert len(s.ch.query(excel.RECORD)['rows'])==6
    assert Pipeline(s).rollback(task['id'])['status']=='rolled_back'
    with registry_context(s.registry):assert not s.pg.query(excel.RECORD)['rows'] and not s.ch.query(excel.RECORD)['rows']
    assert Path(s.state.ledger_rows('analyst_source')[0]['source_path']).exists()


def test_one_target_failure_retry_preserves_success_and_originals(live_manager,tmp_path,monkeypatch):
    from betalens_db_manager.download_cache import cleanup_download_cache
    s=live_manager;_,task=prepare(s,workbook(tmp_path/'source.xlsx'));pipeline=Pipeline(s)
    with registry_context(s.registry):
        for name in (excel.EXPORT,excel.RECORD):s.schema.apply(s.schema.plan(name)['token'])
    assert pipeline.run(task['id'])['status']=='ready_to_commit'
    original=pipeline._write
    def fail_ch(parent,child,snapshot,target):
        if target=='clickhouse':raise RuntimeError('simulated target unavailable')
        return original(parent,child,snapshot,target)
    monkeypatch.setattr(pipeline,'_write',fail_ch)
    partial=pipeline.commit(task['id']);assert partial['status']=='partial'
    with registry_context(s.registry):
        assert len(s.pg.query(excel.RECORD)['rows'])==6
        assert not s.ch.query(excel.RECORD)['rows']
    monkeypatch.setattr(pipeline,'_write',original)
    result=pipeline.commit(task['id']);assert result['status']=='completed',result.get('error')
    with registry_context(s.registry):assert len(s.ch.query(excel.RECORD)['rows'])==6
    cleanup_download_cache(s,job=task['id'])
    assert Path(s.state.ledger_rows('analyst_source')[0]['source_path']).is_file()
    assert pipeline.rollback(task['id'])['status']=='rolled_back'
