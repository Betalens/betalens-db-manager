"""Verified, restartable daily projection of published governance revisions."""
from datetime import datetime

from .comparison import typed, typed_row_key, typed_row_hash
from .pipeline_cache import save_journal, load_journal
from .pipeline_store import PipelineStore
from .publishing import existing
from .trade_status_rules import validate_scopes
from .util import digest, now


def daily_rows(scope, revision):
    """Expand only the explicitly verified open days of this snapshot."""
    validate_scopes('trade_status', [scope])
    by_code = {}
    for row in scope['rows']:
        by_code.setdefault(row['security_code'], []).append(row)
    for code, days in sorted(scope['evidence']['open_days'].items()):
        intervals = sorted(by_code.get(code, []), key=lambda r:r['valid_from'])
        position = 0
        for day in days:
            while position < len(intervals) and intervals[position]['valid_to'] <= day:
                position += 1
            if position == len(intervals) or not intervals[position]['valid_from'] <= day < intervals[position]['valid_to']:
                raise ValueError('治理区间未覆盖每日事实')
            interval = intervals[position]
            yield dict(asset_type='stock',security_code=code,trade_date=day,
                is_tradable=interval['is_tradable'],status_code=interval['reason'],
                import_task_id=revision['import_task_id'],ingested_at=revision['ingested_at'])


def exact_intent(spec, rows, before):
    """Replace a whole fact, including NULL; never preserve an obsolete value."""
    changes = [];checks=[]
    for raw in rows:
        after = typed(spec, raw); key = typed_row_key(spec, after); old = before.get(key)
        old = typed(spec, old) if old is not None else None
        before_hash = typed_row_hash(old) if old is not None else None
        after_hash = typed_row_hash(after)
        # The precondition lookup needs primary keys only. Full before/after
        # facts remain in changes and in their hash-checked journal images.
        checks.append(dict(key={name:after[name] for name in spec.keys},
                           row_key=key,before_hash=before_hash))
        if old is not None and before_hash == after_hash:
            continue
        changes.append(dict(row_key=key,before=old,after=after,
            before_hash=before_hash,after_hash=after_hash))
    return dict(changes=changes,checks=checks,counts={'inserted':sum(c['before'] is None for c in changes),
                'updated':sum(c['before'] is not None for c in changes),'skipped':len(rows)-len(changes),'conflicts':0})


def apply_intent(service, target, job, batch, spec, intent, *, inverse=False):
    from .pipeline_writer import _GOVERNED_INTENT, pg_apply, ch_apply
    db = service.pg if target == 'postgres' else service.ch
    # This synchronous private capability authorizes exactly these live
    # objects. Journal hashes and remaining_changes protect the row images;
    # serializing the entire intent twice adds no further write precondition.
    token = _GOVERNED_INTENT.set((db,intent))
    try:
        return pg_apply(db,spec,intent) if target == 'postgres' else ch_apply(db,service.state,job,batch,spec,intent,inverse=inverse)
    finally:
        _GOVERNED_INTENT.reset(token)


def project(service, target, job, revision_id, *, batch_rows=150000):
    from .reference_storage import ReferenceStore
    from .pipeline import target_lock
    ref = ReferenceStore(service,target)
    # Verify the complete immutable revision and the currently published head.
    with ref._read() as connection:
        control = ref._control(connection,revision_ids=[revision_id])
    revision = next(r for r in control[0] if r['revision_id'] == revision_id)
    if revision['module'] != 'trade_status':
        raise ValueError('每日事实只能投影交易状态修订')
    snapshot = ref.snapshot(scope_ids=revision['scope_ids'])
    if any(snapshot['heads'].get(s) != revision_id for s in revision['scope_ids']):
        raise ValueError('待投影状态版本已非当前可信发布')
    spec = service.registry.spec('trade_status_daily')
    db = service.pg if target == 'postgres' else service.ch
    journal = PipelineStore(service.state); total = 0
    request = revision.get('request', {})
    requested = request.get('projection_codes', request.get('codes'))
    selected = set(requested) if requested is not None else None
    with target_lock(service,target):
        for scope in snapshot['scopes']:
            scope = {**scope,'rows':[r for r in snapshot['rows'] if r['scope_id']==scope['scope_id']]}
            if selected is not None:
                # The revision still authenticates the whole monthly snapshot.
                # A bounded refresh projects only its requested securities,
                # avoiding needless rewrites of every other daily fact.
                scope = {**scope, 'rows':[r for r in scope['rows'] if r['security_code'] in selected],
                    'evidence':{**scope['evidence'], 'open_days':{c:d for c,d in
                        scope['evidence']['open_days'].items() if c in selected},
                        'observations':{**scope['evidence'].get('observations', {}),
                            'lifecycle':{c:v for c,v in scope['evidence'].get('observations', {}).get('lifecycle', {}).items()
                                         if c in selected}},
                        'listing_pause_events':[e for e in scope['evidence'].get('listing_pause_events', [])
                                               if e.get('code') in selected]}}
            # Validate and freeze context before the first write of this scope.
            from .trade_status_facts import CONTEXT, context_rows
            probes = [{'security_code': code} for code in scope['evidence']['open_days']]
            previous = existing(db, CONTEXT, probes) if probes else {}
            context = list(context_rows(scope, revision, previous.values()))
            pending=[]; block=0
            def flush(rows,number):
                nonlocal total
                batch='governed:'+scope['scope_id']+':'+str(number)
                service.state.check_cancel(job)
                saved=journal.receipt(job,batch,target)
                if saved:
                    intent=load_journal(saved['manifest'],spec)
                else:
                    intent=exact_intent(spec,rows,existing(db,spec,rows))
                    manifest=save_journal(service.settings.state_dir/'pipeline'/job/'journals'/target/batch.replace(':','_'),spec,intent)
                    journal.prepare(job,batch,target,manifest)
                # Exact retry also rechecks ACKed batches; a receipt is not a
                # substitute for actual target values.
                result=apply_intent(service,target,job,batch,spec,intent)
                journal.acknowledge(job,batch,target,dict(result,table=spec.name))
                total+=len(rows)
            for row in daily_rows(scope,revision):
                pending.append(row)
                if len(pending)>=batch_rows:
                    flush(pending,block);pending=[];block+=1
            if pending:flush(pending,block)
            rows = context
            batch = 'governed-context:' + scope['scope_id']
            saved = journal.receipt(job, batch, target)
            if saved:
                intent = load_journal(saved['manifest'], CONTEXT)
            else:
                intent = exact_intent(CONTEXT, rows, previous)
                manifest = save_journal(service.settings.state_dir/'pipeline'/job/'journals'/target/
                    batch.replace(':', '_'), CONTEXT, intent)
                journal.prepare(job, batch, target, manifest)
            result = apply_intent(service, target, job, batch, CONTEXT, intent)
            journal.acknowledge(job, batch, target, dict(result, table=CONTEXT.name))
    service.state.invalidate_validation_reports(['trade_status_daily'],[target])
    return {'target':target,'revision_id':revision_id,'rows':total,'verified':True}


def restore(service, job, target, rollback_job):
    from .pipeline import target_lock
    journal=PipelineStore(service.state)
    with target_lock(service,target):
        for saved in reversed(journal.receipts(job)):
            if saved['target']!=target or not saved['batch'].startswith(('governed:', 'governed-context:')):continue
            from .trade_status_facts import CONTEXT
            spec = CONTEXT if saved['batch'].startswith('governed-context:') else service.registry.spec('trade_status_daily')
            original=load_journal(saved['manifest'],spec)
            inverse=dict(counts={},changes=[dict(row_key=c['row_key'],before=c['after'],after=c['before'],
                before_hash=c['after_hash'],after_hash=c['before_hash']) for c in original['changes']])
            apply_intent(service,target,rollback_job,saved['batch'],spec,inverse,inverse=True)
    return {'target':target,'status':'restored'}
