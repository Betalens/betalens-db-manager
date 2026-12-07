"""Wind analyst export contract and lossless, streaming XLSX reader.

An export row is an observation, not a uniquely identified research report.
File content, worksheet and physical row identify it; no broker deduplication
or historical availability is inferred from this export.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path, PurePosixPath
from zipfile import ZipFile
import re
import xml.etree.ElementTree as ET

from .util import digest, dumps, parse_date

SOURCE = 'wind_analyst_excel'
VERSION = 'wind-analyst-excel-v1'
EXPORT = 'analyst_forecast_export'
RECORD = 'analyst_forecast_record'
NS = '{http://schemas.openxmlformats.org/spreadsheetml/2006/main}'
REL = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}'
HEADERS = ('wind_code sec_name organization researcher last_rating pre_rating adj_direction '
           'new_target_price last_target_price last_rating_date eps_y1a eps_ye eps_y1e eps_date '
           'eps_gr_y eps_gr_y1 pe_y1a pe_ye pe_y1e peg_y peg_y1 net_pro_y1a net_pro_ye '
           'net_pro_y1e mb_income_y1a mb_income_ye mb_income_y1e roe_y1a roe_ye roe_y1e '
           'roa_y1a roa_ye roa_y1e ev_ebitda_y1a ev_ebitda_ye ev_ebitda_y1e close '
           'csrc_industry wind_industry').split()
LABELS = ('代码 名称 机构名称 研究员 评级(最新) 评级(前次) 调整方向 目标价(最新) 目标价(前次) '
          '最新评级日期 每股收益(Y-1A) 每股收益(YE) 每股收益(Y+1E) 每股收益预测日期 '
          '每股收益增长率(Y) 每股收益增长率(Y+1) 市盈率(Y-1A) 市盈率(YE) 市盈率(Y+1E) '
          'PEG(Y) PEG(Y+1) 净利润(Y-1A) 净利润(YE) 净利润(Y+1E) 主营业务收入(Y-1A) '
          '主营业务收入(YE) 主营业务收入(Y+1E) ROE(Y-1A) ROE(YE) ROE(Y+1E) '
          'ROA(Y-1A) ROA(YE) ROA(Y+1E) EV/EBITDA(Y-1A) EV/EBITDA(YE) '
          'EV/EBITDA(Y+1E) 最新收盘价 证监会行业 Wind行业').split()
NUMERIC = set(HEADERS[7:9] + HEADERS[10:13] + HEADERS[14:37])
DATES = {'last_rating_date', 'eps_date'}
REQUIRED_META = ('数据集名称', '报告期', '开始日期', '结束日期', '板块ID', '板块名称', '机构名称')


def field(name, kind='text', label=None, nullable=True, **options):
    return dict(name=name, type=kind, zh_name=label or name, description=label or name,
                nullable=nullable, unit='', **options)


def definitions():
    detail = []
    for name, label in zip(HEADERS, LABELS):
        dest = 'security_code' if name == 'wind_code' else name
        kind = 'numeric' if name in NUMERIC else 'date' if name in DATES else 'text'
        f = field(dest, kind, label, name not in {'wind_code', 'organization', 'researcher', *DATES})
        if kind == 'numeric':f.update(precision=38, scale=20, unit='源值（单位待核实）')
        if name in {'sec_name', 'close', 'csrc_industry', 'wind_industry'}:
            f['description'] += '；导出快照字段，历史时点未知'
        detail.append(f)
    detail += [field('export_id', label='文件内容 SHA-256', nullable=False),
               field('sheet_name', label='工作表', nullable=False),
               field('excel_row_no', 'integer', 'Excel 物理行号', False),
               field('forecast_year', 'integer', '预测基准年度 Y', False),
               field('record_id', label='来源行身份', nullable=False),
               field('content_hash', label='年度及全部源字段内容哈希', nullable=False),
               field('quality_flags', label='质量标记 JSON', nullable=False),
               field('event_date', 'date', 'EPS 预测日期（查询日期）', False)]
    export_fields = [field('export_id', label='文件内容 SHA-256', nullable=False),
                     field('sheet_name', label='工作表', nullable=False),
                     field('file_name', label='首次导入文件名', nullable=False),
                     field('forecast_year', 'integer', '预测基准年度 Y', False),
                     field('request_start', 'date', '请求开始日期', False),
                     field('request_end', 'date', '请求结束日期', False),
                     field('observed_start', 'date', '实际观测开始日期'),
                     field('observed_end', 'date', '实际观测结束日期'),
                     field('row_count', 'integer', '有效记录数', False),
                     field('blank_row_count', 'integer', '空行数量', False),
                     field('metadata_json', label='源元数据及双层表头 JSON', nullable=False),
                     field('quality_summary', label='质量统计 JSON', nullable=False),
                     field('parser_version', label='解析规则版本', nullable=False)]
    return [dict(name=EXPORT, zh_name='机构预测导出批次', description='Wind Excel 每个工作表的原始查询范围和观测范围',
                 grain='文件内容和工作表一行', domain='analyst', keys=['export_id', 'sheet_name'],
                 time_field=None, temporal_rule='snapshot', fields=export_fields),
            dict(name=RECORD, zh_name='机构预测原始明细', description='保留导出批次的 Wind 评级与预测明细；不承诺严格历史可得性',
                 grain='导出文件、工作表和原始物理行一条观测', domain='analyst',
                 keys=['security_code', 'event_date', 'record_id'], time_field='event_date',
                 temporal_rule='observations', fields=detail)]


def contracts(service):
    from .canonical import CanonicalTable
    result = {}
    for definition in definitions():
        v = service.registry.validate(definition)
        result[v['name']] = CanonicalTable(v['name'], v['zh_name'], v['description'], v['grain'],
                                          tuple(v['fields']), tuple(v['keys']), v['domain'])
    return result


def register(service):
    for name, spec in contracts(service).items():
        if service.registry.record(name):
            if service.registry.spec(name).hash != spec.hash:
                raise ValueError(name + ': 已登记表定义与 Excel 合同不同，请先处理结构差异')
        else:
            service.registry.save(next(d for d in definitions() if d['name'] == name))
    # The transport is a file; this instance identifies the actual vendor/template.
    if SOURCE not in service.sources.values:
        service.sources.save(dict(source_id=SOURCE, provider='file', label='Wind 机构预测 Excel',
                                 description='手动批量导入，保留原始导出快照', endpoints={}))


def _date(value, epoch):
    if value is None:raise ValueError('必需日期为空')
    if isinstance(value, Decimal):
        if value != value.to_integral_value():raise ValueError('源日期带非零时刻')
        return (epoch + timedelta(days=int(value))).date()
    if isinstance(value, (date, datetime)):
        return value.date() if isinstance(value, datetime) else value
    parsed = datetime.fromisoformat(str(value))
    if parsed.time() != datetime.min.time():raise ValueError('源日期带非零时刻')
    return parsed.date()


def _xml_rows(stream, strings):
    """Retain only the current row. Numeric <v> text never passes through float."""
    context = ET.iterparse(stream, events=('start', 'end'))
    root = next(context)[1]
    data = None;previous = 0
    for event, element in context:
        if event == 'start' and element.tag == NS + 'sheetData':data = element
        if event != 'end' or element.tag != NS + 'row':continue
        row_no = int(element.get('r', '0'))
        if row_no <= previous:raise ValueError('工作表物理行号重复或顺序错误')
        previous = row_no
        values = {}
        for cell in element:
            if cell.tag != NS + 'c':continue
            if cell.find(NS + 'f') is not None:raise ValueError('不接受公式单元格：' + cell.get('r', ''))
            ref = cell.get('r', ''); col = 0
            if not re.fullmatch(r'[A-Z]+[1-9][0-9]*', ref) or int(re.sub(r'^[A-Z]+', '', ref)) != row_no:
                raise ValueError('单元格地址无效：' + ref)
            for ch in ref.rstrip('0123456789'):col = col * 26 + ord(ch) - 64
            if col in values:raise ValueError('单元格重复：' + ref)
            kind = cell.get('t'); raw = cell.findtext(NS + 'v')
            if kind == 's':value = strings[int(raw)] if raw is not None else None
            elif kind == 'inlineStr':value = ''.join(n.text or '' for n in cell.iter(NS + 't'))
            elif kind in {'e', 'b'}:raise ValueError('错误或布尔单元格：' + ref)
            elif raw is None:value = None
            elif kind in {'str', 'd'}:value = raw
            else:value = Decimal(raw)
            values[col] = None if value == '' else value
        yield row_no, values
        element.clear()
        if data is not None:data.clear()
    root.clear()


def scan(path, export_id, *, emit=None, check_cancel=lambda: None):
    """Scan once, optionally emitting bounded batches via the caller's sink."""
    sheets = []
    with ZipFile(path) as archive:
        strings = []
        if 'xl/sharedStrings.xml' in archive.namelist():
            with archive.open('xl/sharedStrings.xml') as stream:
                context = ET.iterparse(stream, events=('start', 'end'));root = next(context)[1]
                for event, element in context:
                    if event == 'end' and element.tag == NS + 'si':
                        strings.append(''.join(n.text or '' for n in element.iter(NS + 't')))
                        element.clear();root.clear()
        workbook = ET.fromstring(archive.read('xl/workbook.xml'))
        props = workbook.find(NS + 'workbookPr')
        epoch = datetime(1904, 1, 1) if props is not None and props.get('date1904') in {'1', 'true'} else datetime(1899, 12, 30)
        rels = {r.get('Id'):r for r in ET.fromstring(archive.read('xl/_rels/workbook.xml.rels'))}
        names = [s.get('name') for s in workbook.find(NS + 'sheets')]
        if not names or len(names) != len(set(names)):raise ValueError('工作表为空或名称重复')
        for sheet in workbook.find(NS + 'sheets'):
            check_cancel();name = sheet.get('name');rel = rels[sheet.get(REL + 'id')]
            if rel.get('TargetMode') == 'External':raise ValueError('不接受外部工作表')
            target = rel.get('Target', '')
            member = target.lstrip('/') if target.startswith('/') else str(PurePosixPath('xl') / target)
            meta = {};header = None;labels = None;year = None;start = end = None
            quality = Counter();rows = blanks = 0;minimum = maximum = None
            seen_content = set();seen_keys = {};codes = set();samples = [];warnings = []
            previous_row = 9;last_physical = 9
            with archive.open(member) as stream:
                for row_no, cells in _xml_rows(stream, strings):
                    if row_no % 1000 == 0:check_cancel()
                    if row_no <= 7:
                        meta[cells.get(1)] = cells.get(2);continue
                    if row_no == 8:
                        header = [cells.get(i) for i in range(1, max(cells, default=0) + 1)]
                        if len(header) != len(set(header)) or set(header) != set(HEADERS):
                            raise ValueError(name + ': 第8行字段新增、缺失或重复')
                        continue
                    if row_no == 9:
                        labels = [cells.get(i) for i in range(1, 40)]
                        if not header or any(not meta.get(k) for k in REQUIRED_META):raise ValueError(name + ': 缺少必需元数据或表头')
                        if labels != [dict(zip(HEADERS, LABELS))[h] for h in header]:raise ValueError(name + ': 第9行中文字段标签变化')
                        if meta['数据集名称'] != '机构预测大全':raise ValueError(name + ': 数据集名称不匹配')
                        year = int(meta['报告期']);start = parse_date(meta['开始日期']);end = parse_date(meta['结束日期'])
                        if Decimal(str(meta['报告期'])) != year or not 1900 <= year <= 2200 or start > end:raise ValueError(name + ': 年度或查询范围无效')
                        continue
                    if not labels:raise ValueError(name + ': 缺少中文表头')
                    blanks += max(0, row_no - previous_row - 1);previous_row = row_no;last_physical = row_no
                    if not any(v is not None for v in cells.values()):blanks += 1;continue
                    if any(k > 39 and v is not None for k, v in cells.items()):raise ValueError(name + ': 行宽超出字段合同')
                    raw = dict(zip(header, (cells.get(i) for i in range(1, 40))))
                    try:
                        if not re.fullmatch(r'\d{6}\.(SZ|SH|BJ)', str(raw['wind_code'] or '')):raise ValueError('证券代码无效')
                        for key in ('organization', 'researcher'):
                            if not isinstance(raw[key], str) or not raw[key].strip():raise ValueError(key + ' 为空或类型错误')
                        for key in DATES:raw[key] = _date(raw[key], epoch)
                        for key in NUMERIC:
                            value = raw[key]
                            if value is not None:
                                number = Decimal(str(value))
                                if not number.is_finite() or abs(number) >= Decimal('1e18') or number.as_tuple().exponent < -20:
                                    raise ValueError(key + ' 超出 Decimal(38,20) 范围')
                                raw[key] = number
                        for key in set(HEADERS) - NUMERIC - DATES:
                            if raw[key] is not None and not isinstance(raw[key], str):raise ValueError(key + ' 应为文本')
                    except (ValueError, InvalidOperation, TypeError) as exc:
                        raise ValueError(f'{name} 第{row_no}行：{exc}') from None
                    flags = []
                    if '*' in raw['organization'] or '*' in raw['researcher']:flags.append('identity_masked')
                    if raw['last_rating_date'] != raw['eps_date']:flags.append('date_disagreement')
                    if any(not start <= raw[k] <= end for k in DATES):flags.append('date_outside_request')
                    if any(v is not None and abs(v) > 1000 for k, v in raw.items() if k.startswith(('roe_', 'roa_', 'eps_gr_', 'peg_', 'pe_', 'ev_ebitda_'))):flags.append('extreme_ratio')
                    content = digest([year, raw])
                    if content in seen_content:flags.append('duplicate_content')
                    seen_content.add(content)
                    key = tuple(raw[k] for k in ('wind_code', 'organization', 'researcher', 'last_rating_date', 'eps_date'))
                    if key in seen_keys and seen_keys[key] != content:flags.append('candidate_key_conflict')
                    seen_keys.setdefault(key, content);quality.update(flags)
                    row = {('security_code' if k == 'wind_code' else k):v for k, v in raw.items()}
                    row.update(export_id=export_id, sheet_name=name, excel_row_no=row_no, forecast_year=year,
                               record_id=digest([SOURCE, export_id, name, row_no]), content_hash=content,
                               quality_flags=dumps(flags), event_date=raw['eps_date'])
                    if emit:emit(RECORD, row)
                    if len(samples) < 3:samples.append(row)
                    if flags and len(warnings) < 10:warnings.append(dict(excel_row_no=row_no, flags=flags, security_code=row['security_code']))
                    codes.add(raw['wind_code']);rows += 1
                    minimum = min(minimum or raw['eps_date'], raw['eps_date']);maximum = max(maximum or raw['eps_date'], raw['eps_date'])
            if year is None:raise ValueError(name + ': 工作表不完整')
            exported = dict(export_id=export_id, sheet_name=name, file_name=Path(path).name, forecast_year=year,
                            request_start=start, request_end=end, observed_start=minimum, observed_end=maximum,
                            row_count=rows, blank_row_count=blanks,
                            metadata_json=dumps(dict(metadata=meta, fields=header, labels=labels)),
                            quality_summary=dumps(dict(quality)), parser_version=VERSION)
            if emit:emit(EXPORT, exported)
            sheets.append({**exported, 'unique_codes':len(codes), 'quality':dict(quality), 'samples':samples,
                           'warning_samples':warnings, 'last_physical_row':last_physical})
    return sheets
