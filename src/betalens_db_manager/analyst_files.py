"""Audited batch file tasks using the existing v2 writers and rollback journals."""
from __future__ import annotations

from collections import Counter
from pathlib import Path
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile

from . import analyst_excel as excel
from .pipeline_cache import file_sha
from .util import atomic_json, digest, dumps, now, parse_date

REVISION = 'analyst-excel-v1'


def _targets(targets):
    if not isinstance(targets, list) or not targets or len(set(targets)) != len(targets) or set(targets) - {'postgres', 'clickhouse'}:
        raise ValueError('请选择有效且不重复的目标库')
    return targets


def _paths(values):
    if not isinstance(values, list) or not values or any(not isinstance(v, str) for v in values):raise ValueError('请提供目录或 Excel 路径列表')
    result = []
    for value in values:
        # The browser can pass a Windows Desktop path to a WSL-hosted manager.
        if os.name != 'nt' and __import__('re').match(r'^[A-Za-z]:[\\/]', value):
            value = '/mnt/' + value[0].lower() + '/' + value[3:].replace('\\', '/')
        p = Path(value).expanduser().resolve(strict=True)
        result.extend(sorted(f for f in p.iterdir() if f.suffix.lower() == '.xlsx' and not f.name.startswith('~$')) if p.is_dir() else [p])
    result = list(dict.fromkeys(result))
    if not result or any(not p.is_file() or p.suffix.lower() != '.xlsx' or p.name.startswith('~$') for p in result):
        raise ValueError('只能导入非临时 XLSX 文件')
    return result


def preview(service, payload):
    if payload.get('source_id', excel.SOURCE) != excel.SOURCE:raise ValueError('未知 Excel 来源')
    targets = _targets(payload.get('targets', ['postgres', 'clickhouse']))
    files = [];seen = set();codes = set();quality = Counter()
    # Disk-backed cross-file indexes keep previews bounded for large batches.
    with tempfile.TemporaryDirectory(prefix='analyst-preview-') as temporary:
        with sqlite3.connect(str(Path(temporary)/'overlap.sqlite')) as index:
            index.execute('CREATE TABLE content (hash TEXT PRIMARY KEY, export_id TEXT) WITHOUT ROWID')
            index.execute('CREATE TABLE candidate (hash TEXT PRIMARY KEY, content TEXT, export_id TEXT) WITHOUT ROWID')
            for path in _paths(payload.get('paths')):
                sha = file_sha(path)
                if sha in seen:continue
                seen.add(sha);overlap = Counter();conflicts = Counter()
                def observe(name, row):
                    if name != excel.RECORD:return
                    codes.add(row['security_code']);content = row['content_hash']
                    old = index.execute('SELECT export_id FROM content WHERE hash=?', (content,)).fetchone()
                    if old and old[0] != sha:overlap[old[0]] += 1
                    index.execute('INSERT OR IGNORE INTO content VALUES (?,?)', (content, sha))
                    key = digest([row[k] for k in ('forecast_year','security_code','organization','researcher','last_rating_date','eps_date')])
                    old = index.execute('SELECT content,export_id FROM candidate WHERE hash=?', (key,)).fetchone()
                    if old and old[1] != sha and old[0] != content:conflicts[old[1]] += 1
                    index.execute('INSERT OR IGNORE INTO candidate VALUES (?,?,?)', (key, content, sha))
                sheets = excel.scan(path, sha, emit=observe)
                if file_sha(path) != sha:raise ValueError('预览期间源文件发生变化')
                for sheet in sheets:quality.update(sheet['quality'])
                previous = service.state.ledger_get('analyst_source', sha) or {}
                files.append(dict(path=str(path), name=path.name, sha256=sha, sheets=sheets,
                                  overlap_with_earlier_files=dict(overlap), candidate_conflicts_with_earlier_files=dict(conflicts),
                                  previously_archived=bool(previous), first_file_name=previous.get('file_name', path.name)))
                index.commit()
    specs = excel.contracts(service)
    manifest = dict(source_id=excel.SOURCE, parser_version=excel.VERSION, targets=targets,
                    contracts={n:s.hash for n,s in specs.items()}, files=files, target=service.settings.fingerprint)
    report = dict(manifest, rows=sum(s['row_count'] for f in files for s in f['sheets']),
                  sheet_count=sum(len(f['sheets']) for f in files), unique_codes=len(codes), quality=dict(quality),
                  notes=['全部指标保存源值，单位待核实', '名称、收盘价及行业属于导出快照',
                         'available_at 未知；查询范围不证明历史完整性', '跨文件保留批次；相同文件重复导入不新增明细'])
    token = report['token'] = digest(report)
    service.state.ledger_put('analyst_preview', token, report)
    return report


def create_task(service, token, *, defer=True):
    report = service.state.ledger_get('analyst_preview', token)
    if not report or digest({k:v for k,v in report.items() if k != 'token'}) != token:
        raise ValueError('Excel 预览凭证无效，请重新预览')
    if report['target'] != service.settings.fingerprint or report['parser_version'] != excel.VERSION:
        raise ValueError('目标或解析规则已变化，请重新预览')
    for name, expected in report['contracts'].items():
        if service.registry.spec(name).hash != expected:raise ValueError('表定义已变化或未登记，请重新预览')
    for f in report['files']:
        if file_sha(f['path']) != f['sha256']:raise ValueError('源文件已变化，请重新预览')
    from .pipeline_options import options
    from .processors import VERSION
    request = dict(datasets=[excel.EXPORT, excel.RECORD], tables=[excel.EXPORT, excel.RECORD],
                   start_date='1900-01-01', end_date='2200-01-01', codes=[], mode='fill_missing', parameters={},
                   targets=report['targets'], sources=['file'], requests_per_minute=service.settings.requests_per_minute,
                   **options({'auto_commit':False}))
    plan = dict(revision=REVISION, pipeline_version=2, request=request, target=service.settings.fingerprint,
                contracts=report['contracts'], canonical_contracts=report['contracts'], mapping_version=excel.VERSION,
                processor_version=VERSION, mapping_snapshots={}, source_contracts={}, retrieval_policies={}, requests=[],
                analyst_files=report, file={'parser_version':excel.VERSION})
    item = service.state.create_job(plan, service.settings.fingerprint)
    if defer:service.state.enqueue(item['id'], 'pipeline_run')
    return service.state.job(item['id'])


def validate_task(service, item):
    report = item['plan']['analyst_files']
    if report.get('token') != digest({k:v for k,v in report.items() if k != 'token'}):raise ValueError('Excel 预览凭证无效，请重新预览')
    if report['target'] != service.settings.fingerprint or report['parser_version'] != excel.VERSION or item['plan']['mapping_version'] != excel.VERSION:
        raise ValueError('Excel 目标或解析规则已变化，请重新审阅')
    if item['plan']['contracts'] != report['contracts'] or item['plan']['canonical_contracts'] != report['contracts']:
        raise ValueError('Excel 表定义快照不一致')
    service.registry.refresh()
    for name, expected in report['contracts'].items():
        if name in service.registry.errors or service.registry.spec(name).hash != expected:raise ValueError('Excel 表定义已变化，请重新审阅')


def download(service, job):
    item = service.state.job(job);validate_task(service, item)
    root = (service.settings.archive_dir or service.settings.state_dir/'archive') / job
    root.mkdir(parents=True, exist_ok=True)
    count = 0;buffers = {};sources = [];part_proofs = [];observed = now();active_sha = None
    def flush(name):
        nonlocal count
        rows = buffers.pop(name, [])
        if not rows:return
        fields = list(rows[0]);part_id = f'file-{count:08d}';count += 1
        path = root/(part_id+'.json.gz')
        raw = dumps({'code':0, 'data':{'fields':fields, 'items':[[r.get(f) for f in fields] for r in rows]}}).encode()
        sha = hashlib.sha256(raw).hexdigest()
        with gzip.open(path, 'wb', compresslevel=1) as stream:stream.write(raw)
        meta = dict(sha256=sha, canonical_table=name, source_sha256=active_sha,
                    source_name='wind', source_id=excel.SOURCE, parser_version=excel.VERSION, fetched_at=observed)
        atomic_json(path.with_suffix('.meta.json'), meta)
        service.state.slice(job, part_id, name, {'source_id':excel.SOURCE, 'endpoint':name},
                            status='downloaded', archive=str(path), sha=sha, rows=len(rows))
        part_proofs.append(dict(id=part_id, dataset=name, sha256=sha, rows=len(rows), metadata_hash=digest(meta)))
        service.state.ledger_put('import_source_archive', digest([job, part_id]), dict(task_id=job, dataset=name,
                    endpoint=excel.SOURCE+':'+name, request_hash=digest([active_sha,part_id]), archive_path=str(path),
                    response_sha256=sha, response_fields=','.join(fields), fetched_at=observed, rows=len(rows)))
    def emit(name, row):
        buffers.setdefault(name, []).append(row)
        if len(buffers[name]) >= 5000:flush(name)
    for f in item['plan']['analyst_files']['files']:
        service.state.check_cancel(job)
        sha = active_sha = f['sha256'];directory = service.settings.state_dir/'source-library'/excel.SOURCE/sha
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        stored = directory/'source.xlsx'
        if stored.exists():
            if file_sha(stored) != sha:raise ValueError('永久 Excel 原件哈希不符')
        else:
            fd, temp = tempfile.mkstemp(dir=directory, suffix='.tmp');os.close(fd)
            try:
                shutil.copyfile(f['path'], temp)
                if file_sha(temp) != sha:raise ValueError('归档期间源文件发生变化')
                os.chmod(temp, 0o600);os.replace(temp, stored)
            finally:Path(temp).unlink(missing_ok=True)
        identity = service.state.ledger_get('analyst_source', sha) or dict(export_id=sha, file_name=f['name'],
                    source_path=str(stored), received_at=observed)
        service.state.ledger_put('analyst_source', sha, identity)
        manifest = directory/'manifest.json'
        if not manifest.exists():atomic_json(manifest, dict(identity, parser_version=excel.VERSION, preview=f['sheets']))
        def source_emit(name, row):
            if name == excel.EXPORT:row['file_name'] = identity['file_name']
            emit(name, row)
        scanned = excel.scan(stored, sha, emit=source_emit, check_cancel=lambda:service.state.check_cancel(job))
        expected = [(s['sheet_name'],s['row_count'],s['quality_summary']) for s in f['sheets']]
        actual = [(s['sheet_name'],s['row_count'],s['quality_summary']) for s in scanned]
        if actual != expected:raise ValueError('解析结果与已确认预览不同')
        for name in list(buffers):flush(name)
        sources.append(dict(path=str(stored), sha256=sha))
        service.state.log(job, 'excel_file_archived', file_name=f['name'], rows=sum(s['row_count'] for s in scanned))
    service.state.ledger_put('file_ingestion', job, dict(task_id=job, complete=True, parts=count,
                             sources=sources, part_proofs=part_proofs, parser_version=excel.VERSION))
    service.state.update_job(job, status='downloaded')


def verify(service, item):
    validate_task(service, item)
    from .source import read_archive
    proof = service.state.ledger_get('file_ingestion', item['id']) or {}
    parts = item['slices']
    files = item['plan']['analyst_files']['files'];expected = {f['sha256'] for f in files}
    if not proof.get('complete') or proof.get('parser_version') != excel.VERSION or proof.get('parts') != len(parts) or {s['sha256'] for s in proof.get('sources', [])} != expected:
        raise ValueError('Excel 归档凭证不完整')
    part_proofs = {p['id']:p for p in proof.get('part_proofs', [])}
    if len(part_proofs) != len(parts):raise ValueError('Excel 分片凭证不完整')
    if sorted(p['id'] for p in parts) != [f'file-{i:08d}' for i in range(len(parts))]:raise ValueError('Excel 分片不连续')
    for source in proof['sources']:
        if Path(source['path']) != service.settings.state_dir/'source-library'/excel.SOURCE/source['sha256']/'source.xlsx':raise ValueError('永久 Excel 原件路径不符')
        if file_sha(source['path']) != source['sha256']:raise ValueError('永久 Excel 原件哈希不符')
    expected_counts = {(f['sha256'],s['sheet_name']):s['row_count'] for f in files for s in f['sheets']}
    counts = Counter();exports = Counter()
    fields = {d['name']:{f['name'] for f in d['fields']} for d in excel.definitions()}
    for part in parts:
        service.state.check_cancel(item['id'])
        data = read_archive(Path(part['archive']), part['sha'])
        meta = json.loads(Path(part['archive']).with_suffix('.meta.json').read_text())
        p = part_proofs.get(part['id'], {})
        if part['status'] != 'downloaded' or part['dataset'] not in fields or p != dict(id=part['id'],dataset=part['dataset'],sha256=part['sha'],rows=part['rows'],metadata_hash=digest(meta)):
            raise ValueError('Excel 分片凭证不一致')
        if meta.get('source_sha256') not in expected or meta.get('source_id') != excel.SOURCE or meta.get('source_name') != 'wind' or meta.get('parser_version') != excel.VERSION or meta.get('canonical_table') != part['dataset'] or meta.get('sha256') != part['sha']:
            raise ValueError('Excel 分片元数据不一致')
        if len(data['items']) != part['rows'] or len(data['fields']) != len(set(data['fields'])) or set(data['fields']) != fields[part['dataset']] or any(len(r) != len(data['fields']) for r in data['items']):
            raise ValueError('Excel 分片行数或字段不一致')
        for values in data['items']:
            row = dict(zip(data['fields'], values));key = (row['export_id'],row['sheet_name'])
            if row['export_id'] != meta['source_sha256'] or key not in expected_counts:raise ValueError('Excel 分片来源身份不符')
            if part['dataset'] == excel.RECORD:
                if row['record_id'] != digest([excel.SOURCE,*key,row['excel_row_no']]) or row['event_date'] != row['eps_date']:
                    raise ValueError('Excel 原始行身份不符')
                counts[key] += 1
            else:
                if row['row_count'] != expected_counts[key]:raise ValueError('Excel 导出行数不符')
                exports[key] += 1
    if any(counts[k] != v or exports[k] != 1 for k,v in expected_counts.items()):raise ValueError('Excel 工作表归档行数不完整')


def build_rows(service, item):
    from .source import read_archive
    from .comparison import typed
    result = {}
    for part in item['slices']:
        name = part['dataset'];spec = service.registry.spec(name)
        data = read_archive(Path(part['archive']), part['sha'])
        meta = json.loads(Path(part['archive']).with_suffix('.meta.json').read_text())
        for values in data['items']:
            raw = dict(zip(data['fields'], values))
            event = parse_date(raw['event_date']) if name == excel.RECORD else None
            row = service._canonical_record(spec, raw, excel.SOURCE, item['id'], meta['fetched_at'],
                                            int(raw.get('excel_row_no', 0)), raw, event,
                                            availability_basis='unknown_export_snapshot', source_name='wind')
            row['source_id'] = excel.SOURCE;row['mapping_version'] = excel.VERSION
            result.setdefault(name, []).append(typed(spec, row))
    return result, []


def source_preview(service, item, dataset=None, limit=100):
    from .source import read_archive
    size = max(1,min(limit,100));samples = [];conversions = [];fields = {}
    for part in item['slices']:
        if dataset and part['dataset'] != dataset:continue
        data = read_archive(Path(part['archive']),part['sha']);name = part['dataset']
        spec = service.registry.spec(name);declared = {f['name']:f for f in spec.fields}
        for f in data['fields']:fields[(name,f)] = dict(dataset=name,field=f,registered=f in declared)
        for values in data['items'][:size-len(samples)]:
            row = dict(zip(data['fields'],values));n = row.get('excel_row_no',0)
            samples.append(dict(dataset=name,source_row=n,**row))
            if len(conversions) < 3*len(spec.fields):
                for f in data['fields']:
                    conversions.append(dict(dataset=name,source_row=n,source_field=f,canonical_table=name,
                         canonical_column=f,raw_value=row[f],converted_value=row[f],multiplier='1',
                         target_unit=declared[f].get('unit',''),rule=excel.VERSION))
        if len(samples) >= size:break
    return dict(fields=list(fields.values()),rows=samples,conversions=conversions)


def audit_preview(service, item, snapshot):
    """Show target-specific differences before the existing manual commit step."""
    from .pipeline_cache import read_rows
    from .canonical import registry_context
    tables = []
    with registry_context(service.registry):
        for target in item['plan']['request']['targets']:
            db = service.pg if target == 'postgres' else service.ch
            for name, parts in snapshot['tables'].items():
                spec = service.registry.spec(name);counts = Counter();sample = [];changes = []
                for part in parts:
                    service.state.check_cancel(item['id']);rows = read_rows(part,spec)
                    comparison = db.compare(spec,rows,'fill_missing');counts.update(comparison['counts'])
                    sample.extend(rows[:max(0,3-len(sample))])
                    changes.extend(comparison['changes'][:max(0,3-len(changes))])
                tables.append(dict(target=target,table=name,counts=dict(counts),normalized_sample=sample,change_sample=changes))
    report = dict(tables=tables,reject_sample=[],reviewed_at=now(),notice='提交时重新核验归档、合同和目标值；相同来源行的业务值冲突会阻断写入')
    service.state.update_job(item['id'],preview=report)
    return report
