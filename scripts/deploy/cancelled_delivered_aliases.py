"""Manual cancelled-job retirement with bijective historical/registered custody.

No default retention, diagnostic, orphan or conflict path uses this extension.
Byte verification and transport precede the existing bounded database fences.
"""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import time
from urllib.parse import urlsplit

SECONDS = 5


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def owner_sql(n, pairs, hub):
    sql = n['locked_sql'](pairs, hub)
    if hub:
        old = 'AND NOT EXISTS (SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)'
        require(sql.count(old) == 1, 'historical alias owner guard changed')
        sql = sql.replace(old, '''AND EXISTS (SELECT FROM progressive_historical_raw_archives x
            WHERE x.sim_job_id=j.id AND x.assignment_signature=c.signature)
          AND (SELECT count(*) FROM progressive_historical_raw_archives x
            WHERE x.sim_job_id=j.id AND x.assignment_signature=c.signature)<=j.completed_cases
          AND j.completed_cases=(SELECT count(*) FROM progressive_remote_evidence_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(DISTINCT result_attempt_id) FROM progressive_remote_evidence_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM sync_brokered_evidence_uploads x WHERE x.engine_job_id=j.id::text)
          AND NOT EXISTS(SELECT FROM progressive_remote_diagnostic_receipts x WHERE x.sim_job_id=j.id)''')
    else:
        old_reclaim = '''AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims t WHERE t.sim_job_id=j.id AND
                (t.completed_at IS NULL OR t.claim_expires_at>now()))'''
        require(sql.count(old_reclaim) == 1, 'historical alias reclaim guard changed')
        sql = sql.replace(old_reclaim, '''AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims t WHERE t.sim_job_id=j.id
                AND t.claim_token IS NOT NULL AND t.claim_expires_at>now())''')
    suffix = 'ORDER BY j.id FOR UPDATE OF j SKIP LOCKED'
    require(sql.endswith(suffix), 'historical alias owner lock changed')
    promise = ('p.status=\'cancelled\' AND p."cancelledAt" IS NOT NULL' if hub else
               'p.status=\'expired\' AND p."expiresAt"<=clock_timestamp() AND p."expiredAt" IS NOT NULL')
    extra = f'''AND j.status='cancelled' AND j.engine_state='cancelled' AND {promise}
      AND (j.ingest_lease_expires_at IS NULL OR j.ingest_lease_expires_at<=now())
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.parent_job_id=j.id
        OR child.request_payload#>>'{{engineRequest,continue_from,engine_job_id}}'=j.id::text
        OR child.request_payload#>>'{{remoteProgressiveExecution,request,continue_from,engine_job_id}}'=j.id::text)
      AND NOT EXISTS(SELECT FROM result_media m WHERE split_part(m.storage_key,'/',2)=j.id::text)
      AND NOT EXISTS(SELECT FROM field_render_cache m WHERE split_part(m.storage_key,'/',2)=j.id::text)
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines x WHERE x.engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines x WHERE x.engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue q WHERE q.latest_result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans q WHERE q.parent_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_urans_requests q WHERE q.continue_from_result_id IN
        (SELECT result_id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','submitted','running','ingesting'))
      AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions q WHERE q.result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.requested_action='continue_exact_case'
        AND q.state IN ('pending','routing','routed','waiting','blocked'))
    '''
    if not hub:
        extra += f'''AND j.request_payload#>>'{{remoteProgressiveExecution,solverId}}'='{n['N']['SOLVER']}'
          AND j.request_payload#>>'{{remoteProgressiveExecution,promiseId}}'=p.id::text
          AND EXISTS(SELECT FROM sync_api_settings settings WHERE settings.id=1
            AND settings.remote_solver_registered_id='{n['N']['SOLVER']}'
            AND settings.upstream_base_url=j.request_payload->>'upstreamBaseUrl'
            AND settings.upstream_base_url=p.source_base_url)
          AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts x WHERE x.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims x WHERE x.sim_job_id=j.id AND x.claim_expires_at>now())
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries x WHERE x.sim_job_id=j.id
            AND x.claim_token IS NOT NULL AND x.claim_expires_at>now())
          AND NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads x WHERE x.engine_job_id=j.id::text
            AND (x.claim_token IS NOT NULL OR x.claim_expires_at>now()
              OR x.state NOT IN ('bound','failed','expired') OR x.revoked_at IS NOT NULL))
          AND j.completed_cases=(SELECT count(*) FROM progressive_worker_hub_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(DISTINCT result_attempt_id) FROM progressive_worker_hub_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM progressive_worker_archive_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(DISTINCT brokered_upload_id) FROM progressive_worker_archive_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM progressive_worker_archive_reclaims x WHERE x.sim_job_id=j.id)
        '''
    return sql[:-len(suffix)] + extra + ' ORDER BY j.id'


def aliases_sql(n, pairs):
    # Explicit value-level equality: a newer registered report sequence may
    # name the same immutable bytes. Verification events are separate, so the
    # historical event may precede the bound upload event but can never follow
    # it. No date comparison substitutes for the live generation proof below.
    fields = ('solver_id', 'source_instance_id', 'promise_id', 'stored_sha256', 'tar_sha256',
              'manifest_sha256', 'bundled_file_count', 'zstd_level', 'bucket', 'object_key',
              'generation', 'crc32c')
    match = ' AND '.join(f'h.{key}=u.{key}' for key in fields)
    return f'''WITH chosen(id,signature) AS {n['selection'](pairs)}
      SELECT h.sim_job_id,jsonb_build_object('point',h.point_content_signature,
        'sequence',h.sequence,'assignment',h.assignment_signature,'alias',to_jsonb(h))
      FROM chosen c JOIN sim_jobs j ON j.id=c.id AND j.engine_job_id=j.id::text
      JOIN progressive_historical_raw_archives h ON h.sim_job_id=c.id AND h.assignment_signature=c.signature
      JOIN progressive_remote_evidence_receipts r ON r.sim_job_id=h.sim_job_id
        AND r.point_content_signature=h.point_content_signature AND h.sequence<=r.sequence
      JOIN progressive_remote_dispatches d ON d.sim_job_id=h.sim_job_id AND d.promise_id=h.promise_id
        AND d.solver_id=h.solver_id AND d.content_signature=h.assignment_signature
        AND d.envelope#>>'{{scope,executionId}}'=j.id::text
        AND d.envelope#>>'{{scope,generationId}}'='{n['GENERATION']}'
        AND d.envelope#>>'{{scope,epochId}}'='{n['N']['CURRENT']}'
      JOIN sync_sweep_promises p ON p.id=h.promise_id AND p.source_instance_id=h.source_instance_id
        AND p.registered_solver_id='{n['N']['SOLVER']}'
        AND p.status='cancelled' AND p."cancelledAt" IS NOT NULL
      JOIN registered_remote_solvers owner ON owner.id=h.solver_id AND owner.instance_id=h.source_instance_id
        AND owner.revoked_at IS NULL
      JOIN sync_brokered_evidence_uploads u ON u.engine_job_id=h.sim_job_id::text
        AND u.canonical_result_attempt_id=r.result_attempt_id AND u.state='bound'
        AND u.bound_at IS NOT NULL AND u.verified_at IS NOT NULL AND u.revoked_at IS NULL
        AND isfinite(h.verified_at) AND isfinite(u.verified_at) AND h.verified_at<=u.verified_at
        AND {match}
        AND h.stored_bytes=u.stored_byte_size AND h.tar_bytes=u.tar_byte_size AND h.manifest_bytes=u.manifest_byte_size
      WHERE j.campaign_id='{n['N']['CAMPAIGN']}' AND j.status='cancelled' AND j.engine_state='cancelled'
        AND EXISTS (SELECT FROM calculation_epochs WHERE current AND id='{n['N']['CURRENT']}')
        AND EXISTS (SELECT FROM progressive_generations WHERE id='{n['GENERATION']}'
          AND epoch_id='{n['N']['CURRENT']}' AND campaign_id=j.campaign_id AND status='active' AND NOT benchmark_only)
      ORDER BY h.sim_job_id,h.point_content_signature'''


def historical_rows_sql(n, pairs):
    return f'''WITH chosen(id,signature) AS {n['selection'](pairs)}
      SELECT h.sim_job_id,jsonb_build_object('point',h.point_content_signature,
        'sequence',h.sequence,'assignment',h.assignment_signature)::text
      FROM chosen c JOIN progressive_historical_raw_archives h ON h.sim_job_id=c.id
      ORDER BY h.sim_job_id,h.point_content_signature'''


def reference_projection(alias='ref'):
    return f'''jsonb_build_object(
        'id',{alias}.id,'localKind',{alias}.local_kind,'localRowId',{alias}.local_row_id,
        'localStorageKey',{alias}.local_storage_key,'resultId',{alias}.result_id,
        'resultAttemptId',{alias}.result_attempt_id,'sourceInstanceId',{alias}.source_instance_id,
        'remoteResultId',{alias}.remote_result_id,'remoteArtifactId',{alias}.remote_artifact_id,
        'remoteDownloadUrl',{alias}.remote_download_url,'remoteRenderUrl',{alias}.remote_render_url,
        'sha256',{alias}.sha256,'byteSize',{alias}.byte_size,'mimeType',{alias}.mime_type,
        'availability',{alias}.availability,'cachedStorageKey',{alias}.cached_storage_key,
        'metadata',{alias}.metadata)'''


def reference_rows_sql(n, pairs):
    chosen = n['selection'](pairs)
    return f'''WITH chosen(id,signature) AS {chosen}
      SELECT ref.id,{reference_projection()}::text
      FROM remote_asset_references ref
      WHERE ref.result_attempt_id IN (SELECT a.id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
        OR ref.result_id IN (SELECT a.result_id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
        OR split_part(ref.local_storage_key,'/',2) IN (SELECT id::text FROM chosen)
        OR split_part(ref.cached_storage_key,'/',2) IN (SELECT id::text FROM chosen)
      ORDER BY ref.id'''


def external_reference_rows_sql(n, reference_ids):
    require(reference_ids and all(n['UUID'].fullmatch(str(value)) for value in reference_ids),
            'worker external reference id shape')
    ids = ','.join("'" + str(value) + "'::uuid" for value in sorted(reference_ids))
    return f'''SELECT ref.id,jsonb_build_object(
        'ownerJob',owner_job.id,'ownerAttempt',owner.id,'ownerResult',owner.result_id,
        'ownerEngineJobId',owner.engine_job_id,'ownerStatus',owner_job.status,
        'ownerEngineState',owner_job.engine_state,'ownerFinishedAt',owner_job."finishedAt",
        'ownerIngestedAt',owner_job."ingestedAt",'ownerIngestLeaseToken',owner_job.ingest_lease_token,
        'ownerBundles',COALESCE((SELECT jsonb_agg(jsonb_build_object(
            'id',bundle.id,'kind',bundle.kind,'storageKey',bundle.storage_key,
            'mimeType',bundle.mime_type,'sha256',bundle.sha256,'byteSize',bundle.byte_size)
            ORDER BY bundle.id)
          FROM solver_evidence_artifacts bundle
          WHERE bundle.result_attempt_id=owner.id AND bundle.result_id=owner.result_id
            AND bundle.kind='engine_bundle'), '[]'::jsonb),
        'ownerArchives',COALESCE((SELECT jsonb_agg(jsonb_build_object(
            'job',archive.sim_job_id,'point',archive.point_content_signature,
            'brokeredUploadId',archive.brokered_upload_id,'receipt',archive.receipt->'receipt',
            'receiptHmac',archive.receipt->>'receiptHmac','receivedAt',archive.received_at,
            'deliveredAt',hub.delivered_at) ORDER BY archive.point_content_signature)
          FROM progressive_worker_hub_receipts hub
          JOIN progressive_worker_archive_receipts archive
            ON archive.sim_job_id=hub.sim_job_id
           AND archive.point_content_signature=hub.point_content_signature
          WHERE hub.sim_job_id=owner.sim_job_id AND hub.result_attempt_id=owner.id), '[]'::jsonb)
      )::text
      FROM remote_asset_references ref
      LEFT JOIN result_attempts owner
        ON owner.id=ref.result_attempt_id AND owner.result_id=ref.result_id
      LEFT JOIN sim_jobs owner_job ON owner_job.id=owner.sim_job_id
      WHERE ref.id IN ({ids})
      ORDER BY ref.id'''


REFERENCE_METADATA_KEYS = frozenset((
    'bucket', 'crc32c', 'source', 'authMode', 'objectKey', 'generation',
    'hubBaseUrl', 'brokeredUploadId', 'registeredSolverId'))


REMOTE_HUB_SYNC_PATH = '/api/sync/v1'
LOOPBACK_HOSTNAMES = frozenset(('localhost', '127.0.0.1', '::1'))


def canonical_worker_hub_base_url(value):
    require(type(value) is str and value and value == value.strip(),
            'worker reference hub origin')
    try:
        parsed = urlsplit(value)
        hostname, port = parsed.hostname, parsed.port
    except ValueError:
        raise ValueError('worker reference hub origin')
    scheme = parsed.scheme.lower()
    require(scheme in ('http', 'https') and hostname and parsed.username is None
            and parsed.password is None and not parsed.query and not parsed.fragment
            and parsed.path == REMOTE_HUB_SYNC_PATH, 'worker reference hub origin')
    hostname = hostname.lower()
    if scheme == 'http':
        require(hostname in LOOPBACK_HOSTNAMES, 'worker reference hub origin')
    host = '[' + hostname + ']' if ':' in hostname else hostname
    authority = host
    if port is not None and not ((scheme == 'http' and port == 80) or
                                 (scheme == 'https' and port == 443)):
        authority += ':' + str(port)
    canonical = f'{scheme}://{authority}{REMOTE_HUB_SYNC_PATH}'
    require(value == canonical, 'worker reference hub origin')
    return canonical


def exact_worker_download_url(n, metadata, brokered_upload_id, supplied):
    base = canonical_worker_hub_base_url(metadata.get('hubBaseUrl'))
    require(n['UUID'].fullmatch(str(brokered_upload_id)) and type(supplied) is str,
            'worker reference download identity')
    expected = f'{base}/evidence-uploads/{brokered_upload_id}/download'
    try:
        parsed = urlsplit(supplied)
    except ValueError:
        raise ValueError('worker reference download identity')
    require(parsed.username is None and parsed.password is None and not parsed.query
            and not parsed.fragment and supplied == expected,
            'worker reference download identity')
    return expected


def validate_worker_reference(n, job, point, reference):
    receipt = point.get('receipt')
    require(type(receipt) is dict and type(receipt.get('remote')) is dict
            and type(receipt.get('canonical')) is dict, 'worker reference receipt missing')
    remote, canonical = receipt['remote'], receipt['canonical']
    bundles = point.get('bundles')
    require(type(bundles) is list and len(bundles) == 1, 'worker reference bundle link')
    bundle = bundles[0]
    metadata = reference.get('metadata')
    require(type(metadata) is dict and set(metadata) == REFERENCE_METADATA_KEYS,
            'worker reference metadata shape')
    job_prefix = f"jobs/{job}/cases/{point['case']}/"
    require(n['UUID'].fullmatch(str(reference.get('id')))
            and reference.get('localKind') == 'evidence_artifact'
            and n['UUID'].fullmatch(str(reference.get('localRowId')))
            and reference.get('localRowId') == bundle.get('id')
            and reference.get('localStorageKey') == bundle.get('storageKey')
            and re.fullmatch(re.escape(job_prefix) + r'a[0-9]+/evidence/engine_evidence\.tar\.zst',
                             str(reference.get('localStorageKey')))
            and reference.get('resultId') == point.get('rid')
            and reference.get('resultAttemptId') == point.get('remote')
            and reference.get('sourceInstanceId') is None
            and reference.get('remoteResultId') == canonical.get('resultId')
            and reference.get('remoteArtifactId') == canonical.get('artifactId')
            and reference.get('remoteRenderUrl') is None
            and reference.get('sha256') == remote.get('storedSha256')
            and type(reference.get('byteSize')) is int and reference.get('byteSize') == remote.get('storedByteSize')
            and reference.get('mimeType') == 'application/zstd'
            and reference.get('availability') == 'remote_only'
            and reference.get('cachedStorageKey') is None,
            'worker reference local or signed identity')
    require(bundle.get('kind') == 'engine_bundle'
            and bundle.get('mimeType') == 'application/zstd'
            and bundle.get('sha256') == remote.get('storedSha256')
            and bundle.get('byteSize') == remote.get('storedByteSize'),
            'worker reference evidence artifact differs')
    base = canonical_worker_hub_base_url(metadata.get('hubBaseUrl'))
    require(metadata == {
        'bucket': remote.get('bucket'), 'crc32c': remote.get('crc32c'),
        'source': 'remote-solver-hub', 'authMode': 'remote_solver_token',
        'objectKey': remote.get('objectKey'), 'generation': remote.get('generation'),
        'hubBaseUrl': base, 'brokeredUploadId': receipt.get('brokeredUploadId'),
        'registeredSolverId': n['N']['SOLVER']},
        'worker reference remote metadata differs')
    exact_worker_download_url(n, metadata, receipt.get('brokeredUploadId'),
                              reference.get('remoteDownloadUrl'))


def validate_external_sibling_reference(n, target_jobs, reference, owner):
    metadata = reference.get('metadata')
    require(type(metadata) is dict and set(metadata) == REFERENCE_METADATA_KEYS,
            'worker external reference metadata shape')
    owner_job = owner.get('ownerJob')
    owner_attempt = owner.get('ownerAttempt')
    owner_result = owner.get('ownerResult')
    require(n['UUID'].fullmatch(str(owner_job)) and owner_job not in target_jobs
            and owner_attempt == reference.get('resultAttemptId')
            and owner_result == reference.get('resultId')
            and owner.get('ownerEngineJobId') == owner_job
            and owner.get('ownerStatus') in ('cancelled', 'failed', 'done')
            and owner.get('ownerEngineState') in ('cancelled', 'failed', 'done')
            and owner.get('ownerFinishedAt') is not None
            and owner.get('ownerIngestedAt') is not None
            and owner.get('ownerIngestLeaseToken') is None,
            'worker external reference owner')
    local = reference.get('localStorageKey')
    require(type(local) is str and re.fullmatch(
        re.escape(f'jobs/{owner_job}/') + r'cases/[A-Za-z0-9._-]+/a[0-9]+/evidence/engine_evidence\.tar\.zst',
        local) is not None, 'worker external reference path')
    require(reference.get('cachedStorageKey') is None and reference.get('sourceInstanceId') is None
            and reference.get('remoteRenderUrl') is None
            and reference.get('localKind') == 'evidence_artifact'
            and n['UUID'].fullmatch(str(reference.get('id')))
            and n['UUID'].fullmatch(str(reference.get('localRowId')))
            and reference.get('mimeType') == 'application/zstd'
            and reference.get('availability') == 'remote_only',
            'worker external reference local identity')
    bundles = owner.get('ownerBundles')
    require(type(bundles) is list and len(bundles) == 1, 'worker external reference bundle')
    bundle = bundles[0]
    require(bundle.get('id') == reference.get('localRowId')
            and bundle.get('kind') == 'engine_bundle'
            and bundle.get('storageKey') == local
            and bundle.get('mimeType') == 'application/zstd'
            and bundle.get('sha256') == reference.get('sha256')
            and type(bundle.get('byteSize')) is int
            and bundle.get('byteSize') == reference.get('byteSize'),
            'worker external reference bundle identity')
    archives = owner.get('ownerArchives')
    require(type(archives) is list and len(archives) == 1, 'worker external reference archive binding')
    archive = archives[0]
    receipt = archive.get('receipt')
    require(archive.get('job') == owner_job and archive.get('receivedAt') is not None
            and archive.get('deliveredAt') is not None
            and type(archive.get('receiptHmac')) is str and len(archive['receiptHmac']) >= 32
            and type(receipt) is dict and receipt.get('kind') == 'hub-progressive-evidence-custody'
            and receipt.get('brokeredUploadId') == archive.get('brokeredUploadId'),
            'worker external reference signed archive')
    remote, canonical, source = receipt.get('remote'), receipt.get('canonical'), receipt.get('source')
    require(type(remote) is dict and type(canonical) is dict and type(source) is dict
            and source.get('engineJobId') == owner_job
            and source.get('solverId') == n['N']['SOLVER']
            and reference.get('remoteResultId') == canonical.get('resultId')
            and reference.get('remoteArtifactId') == canonical.get('artifactId')
            and reference.get('sha256') == remote.get('storedSha256')
            and type(reference.get('byteSize')) is int
            and reference.get('byteSize') == remote.get('storedByteSize'),
            'worker external reference signed identity')
    require(metadata == {
        'bucket': remote.get('bucket'), 'crc32c': remote.get('crc32c'),
        'source': 'remote-solver-hub', 'authMode': 'remote_solver_token',
        'objectKey': remote.get('objectKey'), 'generation': remote.get('generation'),
        'hubBaseUrl': metadata.get('hubBaseUrl'),
        'brokeredUploadId': receipt.get('brokeredUploadId'),
        'registeredSolverId': n['N']['SOLVER']},
        'worker external reference metadata identity')
    exact_worker_download_url(n, metadata, receipt.get('brokeredUploadId'),
                              reference.get('remoteDownloadUrl'))
    return archive


def validate_worker_references(n, job, points):
    pending = []
    seen = set()
    for point in points:
        refs = point.get('refs')
        require(type(refs) is list, 'worker reference inventory missing')
        if refs:
            require(len(refs) == 1, 'worker reference alias set')
            validate_worker_reference(n, job, point, refs[0])
            require(refs[0]['id'] not in seen, 'worker reference alias duplicated')
            seen.add(refs[0]['id'])
        reclaim = point.get('reclaim')
        require(type(reclaim) is dict, 'worker reclaim inventory missing')
        if reclaim.get('completedAt') is None:
            require(len(refs) == 1 and reclaim.get('claimToken') is None,
                    'pending worker reclaim lacks verified reference')
            pending.append((point, refs[0]))
    return pending


def pending_reclaim_postproof_sql(n, pair):
    chosen = n['selection']([pair])
    return f'''WITH chosen(id,signature) AS {chosen}
      SELECT reclaim.sim_job_id,reclaim.point_content_signature,ref.byte_size
      FROM chosen c JOIN sim_jobs job ON job.id=c.id
      JOIN sync_api_settings settings ON settings.id=1
      JOIN sync_sweep_promises promise ON promise.id=(job.request_payload->>'syncPromiseId')::uuid
        AND promise.status='expired' AND promise."expiredAt" IS NOT NULL
        AND promise."expiresAt"<=clock_timestamp()
      JOIN registered_remote_solvers owner ON owner.id=settings.remote_solver_registered_id
        AND owner.revoked_at IS NULL
      JOIN result_attempts attempt ON attempt.sim_job_id=job.id AND attempt.engine_job_id=job.id::text
      JOIN progressive_worker_hub_receipts hub ON hub.sim_job_id=job.id
        AND hub.result_attempt_id=attempt.id
      JOIN progressive_worker_archive_receipts archive ON archive.sim_job_id=hub.sim_job_id
        AND archive.point_content_signature=hub.point_content_signature
      JOIN progressive_worker_archive_reclaims reclaim ON reclaim.sim_job_id=hub.sim_job_id
        AND reclaim.point_content_signature=hub.point_content_signature
      JOIN progressive_worker_reports report ON report.sim_job_id=hub.sim_job_id
        AND report.sequence=hub.sequence
        AND report.content_signature=archive.receipt#>>'{{receipt,source,progressiveEvidence,reportContentSignature}}'
      JOIN solver_evidence_artifacts bundle ON bundle.result_attempt_id=attempt.id
        AND bundle.result_id=attempt.result_id AND bundle.kind='engine_bundle'
      JOIN remote_asset_references ref ON ref.local_row_id=bundle.id
        AND ref.result_id=attempt.result_id AND ref.result_attempt_id=attempt.id
      WHERE reclaim.completed_at IS NULL
        AND reclaim.claim_token IS NULL
        AND (reclaim.claim_expires_at IS NULL OR reclaim.claim_expires_at<=clock_timestamp())
        AND report.acknowledged_at IS NOT NULL AND report.assignment_signature=c.signature
        AND hub.delivered_at IS NOT NULL AND archive.received_at IS NOT NULL
        AND ref.local_kind='evidence_artifact'
        AND ref.local_storage_key=bundle.storage_key
        AND ref.source_instance_id IS NULL AND ref.remote_render_url IS NULL
        AND ref.cached_storage_key IS NULL AND ref.availability='remote_only'
        AND ref.mime_type='application/zstd'
        AND ref.remote_result_id=archive.receipt#>>'{{receipt,canonical,resultId}}'
        AND ref.remote_artifact_id=archive.receipt#>>'{{receipt,canonical,artifactId}}'
        AND ref.sha256=archive.receipt#>>'{{receipt,remote,storedSha256}}'
        AND ref.byte_size=(archive.receipt#>>'{{receipt,remote,storedByteSize}}')::bigint
        AND ref.metadata=jsonb_build_object(
          'bucket',archive.receipt#>>'{{receipt,remote,bucket}}',
          'crc32c',archive.receipt#>>'{{receipt,remote,crc32c}}',
          'source','remote-solver-hub','authMode','remote_solver_token',
          'objectKey',archive.receipt#>>'{{receipt,remote,objectKey}}',
          'generation',archive.receipt#>>'{{receipt,remote,generation}}',
          'hubBaseUrl',settings.upstream_base_url,
          'brokeredUploadId',archive.receipt#>>'{{receipt,brokeredUploadId}}',
          'registeredSolverId',settings.remote_solver_registered_id::text)
        AND ref.remote_download_url=settings.upstream_base_url ||
          '/evidence-uploads/' || (archive.receipt#>>'{{receipt,brokeredUploadId}}') || '/download'
        AND bundle.mime_type='application/zstd'
        AND bundle.sha256=ref.sha256 AND bundle.byte_size=ref.byte_size
        AND NOT EXISTS (SELECT FROM solver_evidence_artifacts other
          WHERE other.result_attempt_id=attempt.id AND other.kind='engine_bundle' AND other.id<>bundle.id)
        AND (SELECT count(*) FROM remote_asset_references other
          WHERE other.result_attempt_id=attempt.id)=1
        AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims claim
          WHERE claim.sim_job_id=job.id AND claim.claim_expires_at>clock_timestamp())
        AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries delivery
          WHERE delivery.sim_job_id=job.id AND delivery.claim_token IS NOT NULL
            AND delivery.claim_expires_at>clock_timestamp())
        AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads upload
          WHERE upload.engine_job_id=job.id::text
            AND (upload.claim_token IS NOT NULL OR upload.claim_expires_at>clock_timestamp()
              OR upload.state NOT IN ('bound','failed','expired') OR upload.revoked_at IS NOT NULL))
      ORDER BY reclaim.sim_job_id,reclaim.point_content_signature
      FOR UPDATE OF reclaim,archive,hub,report,attempt,bundle,ref,promise NOWAIT'''


def settle_pending_reclaims(n, active, pair, points):
    pending = validate_worker_references(n, pair[0], points)
    if not pending:
        return
    expected = {(pair[0], point['point']): reference['byteSize'] for point, reference in pending}
    require(all(n['SHA'].fullmatch(signature) for _, signature in expected),
            'worker reclaim signature shape')
    rows = active(pending_reclaim_postproof_sql(n, pair))
    actual = {}
    for row in rows:
        job, signature, size = row.split('|')
        require((job, signature) not in actual and type(int(size)) is int, 'worker reclaim postproof ambiguous')
        actual[(job, signature)] = int(size)
    require(actual == expected, 'worker reclaim postproof differs')
    chosen = n['selection']([pair])
    updated = active(f'''WITH chosen(id,signature) AS {chosen}
      UPDATE progressive_worker_archive_reclaims reclaim SET completed_at=clock_timestamp(),
        reclaimed_bytes=ref.byte_size,last_error=NULL
      FROM result_attempts attempt
      JOIN progressive_worker_hub_receipts hub ON hub.sim_job_id=attempt.sim_job_id
        AND hub.result_attempt_id=attempt.id
      JOIN remote_asset_references ref
        ON ref.result_attempt_id=attempt.id AND ref.result_id=attempt.result_id
      JOIN chosen c ON c.id=attempt.sim_job_id
      WHERE reclaim.sim_job_id=attempt.sim_job_id
        AND reclaim.point_content_signature=hub.point_content_signature
        AND reclaim.point_content_signature IN ({','.join("'" + signature + "'" for _, signature in expected)})
        AND reclaim.completed_at IS NULL AND reclaim.claim_token IS NULL
      RETURNING reclaim.sim_job_id,reclaim.point_content_signature''')
    settled = {(row.split('|')[0], row.split('|')[1]) for row in updated}
    require(settled == set(expected), 'worker reclaim settlement changed')


def snapshot(n, query, pairs, hub):
    ready, held = {}, {}
    for line in query(owner_sql(n, pairs, hub)):
        job, engine, count, promise, sibling = line.split('|', 4)
        require(job not in ready and 0 < int(count) <= 64 and json.loads(sibling) is None,
                'historical alias unexpected execution')
        ready[job] = [engine, int(count), promise, [], None]
    selected = [pair for pair in pairs if pair[0] in ready]
    if selected:
        sql = n['points_sql'](selected, hub, historical_aliases=True)
        tail = ' FOR SHARE OF ' + ('a,u,s,b' if hub else 'a,h,l,t') + ' NOWAIT'
        require(sql.endswith(tail), 'historical alias point lock changed')
        for line in query(sql[:-len(tail)]):
            job, item = line.split('|', 1)
            ready[job][3].append(json.loads(item))
        if not hub:
            try:
                referenced = {}
                for line in query(reference_rows_sql(n, selected)):
                    reference_id, item = line.split('|', 1)
                    value = json.loads(item)
                    value_id = str(value.get('id'))
                    require(reference_id == value_id and value_id not in referenced,
                            'worker reference inventory ambiguous')
                    referenced[value_id] = value
                target_refs = {str(ref['id']) for group in ready.values() for point in group[3]
                               for ref in point.get('refs', [])}
                target_attempts = {}
                target_result_jobs = {}
                for job, group in ready.items():
                    for point in group[3]:
                        attempt, result = str(point['remote']), str(point['rid'])
                        require(attempt not in target_attempts,
                                'worker reference target attempt ambiguous')
                        target_attempts[attempt] = (job, result)
                        target_result_jobs.setdefault(result, set()).add(job)
                external_ids = set()
                for value_id, value in referenced.items():
                    attempt = value.get('resultAttemptId')
                    result = value.get('resultId')
                    attempt = str(attempt) if attempt is not None else None
                    result = str(result) if result is not None else None
                    if value_id in target_refs:
                        require(attempt in target_attempts and target_attempts[attempt][1] == result,
                                'worker reference target identity changed')
                        continue
                    require(attempt not in target_attempts,
                            'worker reference target attempt alias')
                    path_jobs = {job for job in target_result_jobs.get(result, ())
                                 if any(str(value.get(key) or '').split('/')[:2] == ['jobs', job]
                                        for key in ('localStorageKey', 'cachedStorageKey'))}
                    require(not path_jobs and result in target_result_jobs and attempt,
                            'worker reference selected directory alias')
                    external_ids.add(value_id)
                proofs = {}
                if external_ids:
                    for line in query(external_reference_rows_sql(n, external_ids)):
                        reference_id, item = line.split('|', 1)
                        require(reference_id not in proofs, 'worker external reference proof ambiguous')
                        proofs[reference_id] = json.loads(item)
                    require(set(proofs) == external_ids, 'worker external reference proof incomplete')
                external_by_job = {job: [] for job, _ in selected}
                for value_id in external_ids:
                    value = referenced[value_id]
                    owner = proofs[value_id]
                    validate_external_sibling_reference(n, {job for job, _ in selected}, value, owner)
                    for job in target_result_jobs[str(value.get('resultId'))]:
                        require(owner.get('ownerJob') != job,
                                'worker external reference belongs to selected job')
                        external_by_job[job].append({'reference': value, 'owner': owner})
                require(target_refs | external_ids == set(referenced),
                        'worker reference inventory changed')
                for job in list(ready):
                    ready[job][4] = external_by_job.get(job, [])
            except (KeyError, TypeError, ValueError):
                for job, _ in selected:
                    held[job] = 'worker-reference-alias'
                    ready.pop(job, None)
        if hub:
            history = {}
            aliases = {}
            for line in query(historical_rows_sql(n, selected)):
                job, value = line.split('|', 1)
                history.setdefault(job, []).append(json.loads(value))
            for line in query(aliases_sql(n, selected)):
                job, value = line.split('|', 1)
                aliases.setdefault(job, []).append(json.loads(value))
            for job, group in list(ready.items()):
                try:
                    historical = history.get(job, [])
                    matched = aliases.get(job, [])
                    historical_keys = {(row['point'], row['sequence'], row['assignment'])
                                       for row in historical}
                    alias_keys = {(row['point'], row['sequence'], row['assignment'])
                                  for row in matched}
                    require(len(historical_keys) == len(historical) and historical_keys
                            and historical_keys == alias_keys,
                            'historical alias exhaustive custody')
                    by_point = {}
                    for row in matched:
                        key = (job, row['point'])
                        require(key not in by_point, 'historical alias ambiguous custody')
                        by_point[key] = row['alias']
                    for point in group[3]:
                        point['alias'] = by_point.pop((job, point['point']), None)
                    require(not by_point, 'historical alias unmatched custody')
                except (KeyError, TypeError, ValueError):
                    held[job] = 'historical-alias-bijection'
                    ready.pop(job, None)
    for job, (_, count, _, points, _) in list(ready.items()):
        try:
            if not hub:
                validate_worker_references(n, job, points)
        except (KeyError, TypeError, ValueError):
            held[job] = 'worker-reference-alias'
            del ready[job]
            continue
        if not n['complete_inventory'](points, count, hub) or (hub and
                not any(p.get('alias') is not None for p in points)):
            held[job] = 'historical-alias-bijection'
            del ready[job]
    for job, _ in pairs:
        if job not in ready and job not in held:
            held[job] = 'hub-alias-owner' if hub else 'worker-alias-owner'
    return ready, held


def read_only(n, query, pairs, hub):
    query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
    try:
        return snapshot(n, query, pairs, hub)
    finally:
        query('ROLLBACK')


@contextlib.contextmanager
def final_gate(n, gates, query, pair, hub, pinned, *, until=None):
    query('BEGIN')
    try:
        deadline = min(time.monotonic() + SECONDS, until if until is not None else float('inf'))
        def active(sql):
            left = int((deadline - time.monotonic()) * 1000)
            require(left > 0, 'historical alias commit deadline')
            result = query(f"SET LOCAL statement_timeout='{left}ms'; " + sql)
            require(time.monotonic() < deadline, 'historical alias commit deadline')
            return result
        active.deadline = deadline
        # Reuse the proven FK barriers and the short NOWAIT phantom gate.
        # No hashing, cloud reader or ordinary snapshot uses these locks.
        gates['fence'](n, active, [pair], hub)
        gates['commit_fence'](active, hub)
        if hub:
            chosen = n['selection']([pair])
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT r.result_attempt_id FROM progressive_remote_evidence_receipts r
              JOIN chosen c ON c.id=r.sim_job_id ORDER BY r.result_attempt_id FOR SHARE OF r NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT s.id FROM solver_evidence_archives s
              JOIN result_attempts a ON a.id=s.result_attempt_id JOIN chosen c ON c.id=a.sim_job_id
              ORDER BY s.id FOR SHARE OF s NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT b.id FROM solver_evidence_blobs b
              JOIN solver_evidence_archives s ON s.blob_id=b.id JOIN result_attempts a ON a.id=s.result_attempt_id
              JOIN chosen c ON c.id=a.sim_job_id ORDER BY b.id FOR SHARE OF b NOWAIT''')
        else:
            chosen = n['selection']([pair])
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT ref.id FROM remote_asset_references ref
              WHERE ref.result_attempt_id IN (SELECT a.id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR ref.result_id IN (SELECT a.result_id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR split_part(ref.local_storage_key,'/',2) IN (SELECT id::text FROM chosen)
                OR split_part(ref.cached_storage_key,'/',2) IN (SELECT id::text FROM chosen)
              ORDER BY ref.id FOR UPDATE OF ref NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT attempt.id
              FROM remote_asset_references ref
              JOIN result_attempts attempt ON attempt.id=ref.result_attempt_id
                AND attempt.result_id=ref.result_id
              WHERE ref.result_attempt_id IN (SELECT a.id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR ref.result_id IN (SELECT a.result_id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR split_part(ref.local_storage_key,'/',2) IN (SELECT id::text FROM chosen)
                OR split_part(ref.cached_storage_key,'/',2) IN (SELECT id::text FROM chosen)
              ORDER BY attempt.id FOR SHARE OF attempt NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT owner_job.id
              FROM remote_asset_references ref
              JOIN result_attempts attempt ON attempt.id=ref.result_attempt_id
                AND attempt.result_id=ref.result_id
              JOIN sim_jobs owner_job ON owner_job.id=attempt.sim_job_id
              WHERE ref.result_attempt_id IN (SELECT a.id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR ref.result_id IN (SELECT a.result_id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR split_part(ref.local_storage_key,'/',2) IN (SELECT id::text FROM chosen)
                OR split_part(ref.cached_storage_key,'/',2) IN (SELECT id::text FROM chosen)
              ORDER BY owner_job.id FOR SHARE OF owner_job NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT bundle.id
              FROM remote_asset_references ref
              JOIN solver_evidence_artifacts bundle ON bundle.id=ref.local_row_id
              WHERE ref.result_attempt_id IN (SELECT a.id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR ref.result_id IN (SELECT a.result_id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                OR split_part(ref.local_storage_key,'/',2) IN (SELECT id::text FROM chosen)
                OR split_part(ref.cached_storage_key,'/',2) IN (SELECT id::text FROM chosen)
              ORDER BY bundle.id FOR SHARE OF bundle NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT bundle.id FROM solver_evidence_artifacts bundle
              WHERE bundle.result_attempt_id IN (SELECT a.id FROM result_attempts a JOIN chosen c ON c.id=a.sim_job_id)
                AND bundle.kind='engine_bundle'
              ORDER BY bundle.id FOR SHARE OF bundle NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT reclaim.sim_job_id,reclaim.point_content_signature
              FROM progressive_worker_archive_reclaims reclaim JOIN chosen c ON c.id=reclaim.sim_job_id
              ORDER BY reclaim.sim_job_id,reclaim.point_content_signature FOR UPDATE OF reclaim NOWAIT''')
        current, held = snapshot(n, active, [pair], hub)
        require(not held and current == pinned, 'historical alias ownership changed')
        if not hub:
            active.worker_points = current[pair[0]][3]
        transaction, = active('SELECT txid_current()::text')
        active.transaction = transaction
        yield active
        require(active('SELECT txid_current_if_assigned()::text') == [transaction], 'historical alias gate lost')
        active('COMMIT')
    except BaseException:
        query('ROLLBACK')
        raise


def raw_files(n, root, folder, point):
    require(set(os.listdir(folder)) == {'engine_evidence.tar.zst', 'evidence_manifest.json', 'openfoam', 'time_directories'},
            'historical alias raw layout')
    manifest = n['checked_bytes'](folder / 'evidence_manifest.json', 64 * 1024**2)
    require(len(manifest) == point['manifestSize'] and hashlib.sha256(manifest).hexdigest() == point['manifest'],
            'historical alias manifest differs')
    m = json.loads(manifest)
    case = folder.parent.parent
    containers = (case, Path('/data/airfoilfoam/jobs') / root.name / case.relative_to(root))
    require(any(m.get('casePath') == str(path) for path in containers), 'historical alias case identity differs')
    require(m.get('bundleExcludes') == ['frames'] and type(m.get('files')) is list and m['files']
            and not any((m.get('media') or {}).get(k) for k in ('requestedFields', 'instantaneous', 'mean', 'video')),
            'historical alias unaccounted outputs')
    expected = {}
    for entry in m['files']:
        rel = Path(entry['path'])
        require(not rel.is_absolute() and '..' not in rel.parts and len(rel.parts) > 1
                and rel.parts[0] in ('openfoam', 'time_directories') and str(rel) == entry['path']
                and rel not in expected, 'historical alias member path')
        expected[rel] = (entry['sha256'], entry['byteSize'])
    bundle = folder / 'engine_evidence.tar.zst'
    archive = n['verify_aborted_bundle'](root, folder, point['manifest'])
    require(list(archive) == [point['sha'], point['size'], point['tarSha'], point['tarSize'], point['members']]
            and point['members'] == len(expected) and n['streamed_digest'](bundle) == (point['sha'], point['size']),
            'historical alias archive differs')
    actual = set()
    for path in folder.rglob('*'):
        st = path.lstat()
        require(not path.is_symlink() and (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode)),
                'historical alias linked or special member')
        if stat.S_ISDIR(st.st_mode) or path in (bundle, folder / 'evidence_manifest.json'):
            continue
        rel = path.relative_to(folder)
        require(rel in expected and n['streamed_digest'](path) == expected[rel], 'historical alias unpacked member differs')
        actual.add(rel)
    require(actual == set(expected), 'historical alias missing unpacked member')
    return {folder / rel for rel in expected} | {bundle}


def scientific(n, root, engine, points):
    require(points and any(p.get('alias') is not None for p in points.values())
            and all('diagnostic' not in p for p in points.values()),
            'historical alias point proof missing')
    paths, raw = set(), []
    def verify(local_root, folder, point):
        raw.append(folder)
        return raw_files(n, local_root, folder, point)
    folders = n['scientific'](root, engine, points, raw_validator=verify, raw_paths=paths)
    require(1 <= len(raw) <= 3, 'historical alias raw folder count')
    return folders, paths


def identity(st):
    return [st.st_dev, st.st_ino, st.st_mode] + ([] if stat.S_ISDIR(st.st_mode) else
            [st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_nlink])


def removal_plan(root):
    # Seal every pathname, including empty directories, before the final gate.
    entries = []
    for path in root.rglob('*'):
        st = path.lstat()
        require(st.st_dev == root.lstat().st_dev and
                (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode)),
                'historical alias foreign entry')
        entries.append([path.relative_to(root).as_posix(), identity(st)])
    require(len(entries) <= 100_000, 'historical alias entry limit')
    return sorted(entries, key=lambda row: (-len(Path(row[0]).parts), row[0]))


def remove(stage, entries, publication, deadline):
    # No recursive rediscovery and no unbounded rmtree under the database gate.
    # A partial removal remains held; it never becomes a new custody proof.
    for name, before in entries:
        require(time.monotonic() < deadline, 'historical alias removal deadline')
        path = stage / name
        st = path.lstat()
        require(identity(st) == before, 'historical alias entry changed before unlink')
        path.rmdir() if stat.S_ISDIR(st.st_mode) else path.unlink()
    require(publication is not None, 'historical alias publication fence missing')
    lock = stage / '.publication.lock'
    st = lock.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_size == 0 and st.st_nlink == 1
            and [st.st_dev, st.st_ino, st.st_ctime_ns, st.st_mtime_ns] == publication
            and time.monotonic() < deadline, 'historical alias publication fence changed')
    lock.unlink()
    stage.rmdir()


def grant_deadline(reply, job, plan, started):
    require(type(reply) is dict and set(reply) == {'job','plan','authorized','maxAgeSeconds'}
            and reply['job'] == job and reply['plan'] == plan and reply['authorized'] is True
            and type(reply['maxAgeSeconds']) in (int,float) and 0 < reply['maxAgeSeconds'] <= SECONDS,
            'historical alias hub gate missing')
    # Start before sending the challenge. Charging the full round trip is
    # conservative even when the two hosts' monotonic clocks differ.
    deadline = started + reply['maxAgeSeconds']
    require(time.monotonic() < deadline, 'historical alias hub grant expired')
    return deadline


def remote(n, gates, pair, hub, cloud, plans, code_sha):
    job, signature = pair
    n['check_volume']()
    with n['database'](False) as query:
        worker, held = read_only(n, query, [pair], False)
        if held:
            print(n['encode'](dict(op='result', result=dict(ok={}, held=held))), flush=True)
            return
        # compare annotates its private copy with native signed custody.
        points = n['compare'](job, json.loads(n['encode'](hub[job])), worker[job])
        for point in points.values():
            pointer, alias = point['receipt']['remote'], point.get('alias')
            if alias is not None:
                require(pointer.get('zstdLevel') == alias['zstd_level'],
                        'historical alias signed pointer differs')
        proof = n['digest'](['cancelled-delivered-historical-aliases-v1', pair, hub, worker, cloud, code_sha])
        apply = plans is not None
        with contextlib.ExitStack() as held_gate:
            active = None
            def guard(item):
                nonlocal active
                require(item['plan'] == plans[job], 'historical alias reviewed plan differs')
                started = time.monotonic()
                print(n['encode'](dict(op='commit', job=job, plan=plans[job])), flush=True)
                reply = gates['read_line'](sys_stdin(), time.monotonic() + 15)
                until = grant_deadline(reply, job, plans[job], started)
                active = held_gate.enter_context(final_gate(n, gates, query, pair, False, worker, until=until))
                return active.deadline
            live = n['N']['in_use'](n['VOLUME'])
            def lease():
                return active is None or (time.monotonic() < active.deadline
                    and active('SELECT txid_current_if_assigned()::text') == [active.transaction])
            info = n['retire'](n['VOLUME'], job, worker[job][0], points, proof, live, lease, apply,
                               plans[job] if apply else None, alias_mode=globals(), final_guard=guard)
            if apply:
                settle_pending_reclaims(n, active, pair, getattr(active, 'worker_points', points))
                require(active is not None and active(n['record_sql'](job, info)) == [job], 'historical alias record mismatch')
        if apply:
            n['confirm_retirement'](n['VOLUME'], job, info)
    print(n['encode'](dict(op='result', result=dict(ok={job: [info['plan'], info['allocatedBytes'], info['files']]}, held={}))), flush=True)


def sys_stdin():
    import sys
    return sys.stdin.buffer


def controller(n, code, gate_code, source, values, discard):
    gates = {}
    exec(compile(gate_code, '<historical commit gates>', 'exec'), gates)
    if discard is None:
        pairs, plans = n['roster'](values), None
    else:
        require(all(len(row) == 3 and n['SHA'].fullmatch(row[2]) for row in values)
                and n['digest'](sorted(values)) == discard, 'exact reviewed alias plan required')
        pairs = n['roster']([row[:2] for row in values])
        plans = {row[0]: row[2] for row in values}
    done = {}
    code_sha = hashlib.sha256((source + code + gate_code).encode()).hexdigest()
    for pair in pairs:
        job = pair[0]
        try:
            with n['database'](True) as query:
                hub, held = read_only(n, query, [pair], True)
                if held:
                    print(n['encode'](dict(ok={}, held=held)), flush=True)
                    continue
                cloud = n['cloud_check'](hub, historical_aliases=True)
                require(set(cloud) == {job} and cloud[job].get('checked') == len(hub[job][3])
                        + sum(p['history'] is not None for p in hub[job][3]) and not cloud[job].get('error'),
                        'historical alias cloud pin not verified')
                current, held = read_only(n, query, [pair], True)
                require(not held and current == hub, 'historical alias changed during cloud verification')
                boot = source + '\nA={};G={};exec(' + repr(code) + ',A);exec(' + repr(gate_code) + ',G);' + \
                    'A["remote"](globals(),G,*json.loads(' + repr(n['encode']([pair, hub, cloud, plans, code_sha])) + '))\n'
                command = 'ionice -c3 nice -n19 ' + shlex.join(['python3', '-IB', '-c',
                    "import json,sys;exec(compile(json.loads(sys.stdin.buffer.readline()),'<historical alias operator>','exec'))"])
                with subprocess.Popen(n['N']['ssh']('hz-solver2') + [command], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
                    try:
                        proc.stdin.write((n['encode'](boot) + '\n').encode()); proc.stdin.flush()
                        response = gates['read_line'](proc.stdout, time.monotonic() + 1800)
                        authorized = False
                        if plans is not None and response.get('op') == 'commit':
                            require(response == dict(op='commit', job=job, plan=plans[job]), 'historical alias worker challenge changed')
                            with final_gate(n, gates, query, pair, True, hub) as active:
                                left = active.deadline - time.monotonic()
                                require(left > 0, 'historical alias hub grant expired')
                                proc.stdin.write((n['encode'](dict(job=job, plan=plans[job], authorized=True,
                                                                 maxAgeSeconds=left)) + '\n').encode())
                                proc.stdin.flush()
                                authorized = True
                                response = gates['read_line'](proc.stdout, active.deadline)
                        require(response.get('op') == 'result' and (plans is None or authorized or response['result'].get('held')),
                                'historical alias worker result missing')
                        out = response['result']
                        require(set(out['ok']).isdisjoint(out['held']) and set(out['ok']) | set(out['held']) == {job}
                                and proc.wait(timeout=2) == 0, 'historical alias worker result incomplete')
                        current, held = read_only(n, query, [pair], True)
                        require(not held and current == hub, 'historical alias ownership changed after worker action')
                        done.update(out['ok'])
                        print(n['encode'](out), flush=True)
                    finally:
                        if proc.poll() is None:
                            proc.kill(); proc.wait(timeout=2)
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            print(n['encode'](dict(ok={}, held={job: str(error)[:160]})), flush=True)
    print(n['encode'](dict(count=len(done), mode='historical-alias-discard' if plans is not None else 'historical-alias-preview',
                          sha=n['digest']([[j, s, done[j][0]] for j, s in pairs if j in done]))), flush=True)
