#!/usr/bin/env bash
# Literal argv for the largest Coordinator commands. Keep cwd and env inherited.
# Each arm is one exec; compare its argv with the previous TOML using shlex.split.
if [ "$#" -ne 1 ]; then
  printf '%s\n' 'Usage: narrow-check.sh CHECK' >&2
  exit 64
fi

case "$1" in
  # test.ingestion-recovery-final / campaign-lock-order-and-guards
  campaign-lock-order-final)
    exec /bin/bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/db test/campaign-profile-enrollment.test.ts -t 'preserves candidate-prefix eligibility and lazily falls back beyond unavailable heads|preserves full-history admission decisions with the first-attempt shortcut|rejects obsolete calculation epochs|reopens only settled FAST budget gaps|claims multiple precise units in order|does not skip locked, deferred|waits for a contended campaign during normal remote admission|locks the campaign before|serializes .* with one transaction|does not hold the sweeper state lock|progressive remote dispatch pins mixed terminal|keeps prior-generation stop safety|does not duplicate an expired execution|allows no new work on pause|prioritizes subsonic CFD targets|keeps low precise in-flight retries|requires a persisted exact physical stop|keeps never-started retry accounting attempt-local|caps repeated never-started submissions|only retries diagnosed infrastructure|progressive remote dispatch retains recovery on its original execution owner|transfers a terminal stopped local recovery parent'
    ;;
  # test.local-steady-startup / complete-native-startup-archive
  startup-archive)
    exec /home/holyglory/XFoilFOAM/.venv/bin/python -c 'import hashlib,json; from pathlib import Path; from airfoilfoam.evidence_store import verify_local_archive_manifest_members; root=Path('"'"'/home/holyglory/XFoilFOAM/.codex-artifacts/mach3-startup-study-20260919'"'"'); manifest=(root/'"'"'cold-evidence_manifest.json'"'"').read_bytes(); archive=root/'"'"'cold-engine_evidence.tar.zst'"'"'; assert hashlib.sha256(manifest).hexdigest()=='"'"'05d34fdd77e12986f5ea329414ce1969239675665261496ebc3d707b207532f2'"'"'; record,count=verify_local_archive_manifest_members(archive,expected_manifest=manifest); assert record.stored_sha256=='"'"'6df963a7c50a36a0a695f64eba703df8a1a31efa7d77bfdb826c76d483c49637'"'"'; assert count==46; print(json.dumps({'"'"'authenticated_members'"'"':count,'"'"'archive_sha256'"'"':record.stored_sha256,'"'"'production_evidence'"'"':False}))'
    ;;
  # test.progressive-report-archive / stopped-progressive-history
  stopped-history-archive)
    exec /bin/bash -c 'repo_git=$(git rev-parse --path-format=absolute --git-common-dir) && export PATH="${repo_git%/*}/.venv/bin:$PATH" && exec /usr/bin/corepack pnpm --filter @aerodb/db exec vitest run test/campaign-profile-enrollment.test.ts -t '"'"'shortens and replays a stopped progressive stage-3 history|shortens current and historical receipt-bearing RANS histories|publishes the exact pointerless URANS cycle history after verified offload|replays a signed remote point after its receipt-bearing RANS history moves to storage|republishes current-scope storage-only evidence append-only and remains idempotent [(](accepted|rejected)[)]'"'"' --reporter=default --reporter=junit --outputFile.junit="$DEVCOORDINATOR_DIAGNOSTICS_DIR/report.xml"'
    ;;
  # test.ingestion-recovery-final / retention-test-types
  retention-types)
    exec /usr/bin/corepack pnpm exec tsc --noEmit --target ES2022 --lib ES2022 --module ESNext --moduleResolution Bundler --moduleDetection force --strict --noImplicitOverride --noFallthroughCasesInSwitch --skipLibCheck --esModuleInterop --allowSyntheticDefaultImports --resolveJsonModule --isolatedModules --types node packages/db/test/progressive-report-retention.test.ts packages/db/test/progressive-stopped-failed-delivery-fixture.ts packages/db/test/progressive-worker-evidence-delivery-fixture.ts packages/db/test/progressive-delivery-selection.test.ts
    ;;
  # test.mach3-startup-continuation / retained-source-preflight
  startup-preflight)
    exec /home/holyglory/XFoilFOAM/.venv/bin/python -c 'import json; from scripts.materials.continue_mach3_startup import load_checkpoint; manifest,report,request,remaining=load_checkpoint('"'"'/home/holyglory/XFoilFOAM/.codex-artifacts/mach3-startup-study-20260919/gen3-reduced-checkpoint'"'"','"'"'592a115e33c2a87d344682e456f06666e552376b606542de133034f2c07142c3'"'"','"'"'packages/db/seed/selig-database/fx60100.dat'"'"','"'"'tests/fixtures/air-thermophysics-audit.json'"'"'); print(json.dumps({'"'"'start_iteration'"'"':manifest['"'"'coordinate'"'"'],'"'"'end_iteration'"'"':request.solver.n_iterations,'"'"'remaining_seconds'"'"':remaining,'"'"'verified_files'"'"':len(manifest['"'"'files'"'"'])}))'
    ;;
  # test.progressive-report-payloads / fixture-types
  payload-fixture-types)
    exec /usr/bin/corepack pnpm exec tsc --noEmit --target ES2022 --lib ES2022 --module ESNext --moduleResolution Bundler --strict --skipLibCheck --esModuleInterop --types node packages/db/test/progressive-report-retention.test.ts packages/db/test/progressive-worker-report-fixture.ts packages/db/test/progressive-worker-evidence-fixture.ts packages/db/test/progressive-evidence-custody-fixture.ts packages/db/test/progressive-evidence-reuse-fixture.ts packages/db/test/progressive-stopped-failed-delivery-fixture.ts
    ;;
  # test.history-transfer / frozen-production-cohort
  history-cohort)
    exec .venv/bin/python -m scripts.materials.validate_history_transfer --source .codex-artifacts/history-transfer-export-20260922.json --selection .codex-artifacts/history-transfer-selection-20260922.json --parameters .codex-artifacts/history-diagnostics-worktree/.codex-artifacts/history-bias-comparison/frozen-parameters.json --prior-directory .codex-artifacts/independent-history-cohort-20260920 --pilot .codex-artifacts/history-population-20260919/cohort.json --destination .codex-artifacts/history-transfer-study-20260928-r2
    ;;
  # test.ingestion-recovery-final / settlement-campaign-regressions
  settlement-campaigns)
    exec /bin/bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/db test/campaign-profile-enrollment.test.ts -t 'retains exact stopped failed attempts|recovers terminal remote material failure ingestion|delivers an exact physical case beside a retained terminal material diagnostic|reopens an evidence-bearing material-domain gap|reopens an attempt-two material-domain gap|progressive remote dispatch pins one exact request|bounded progressive numerical recovery|bounded completion retry eligibility|recovers an all-diagnostic original sweep'
    ;;
  # test.local-step-smoothing / contract
  step-smoothing)
    exec /home/holyglory/.local/bin/uv run --frozen --extra dev --python /usr/bin/python3 -m pytest tests/test_local_time_step_smoothing.py tests/test_compressible_case.py tests/test_compressible_execution.py tests/test_local_steady_startup.py tests/test_mach3_failure_reproduction.py tests/test_models.py tests/test_api.py tests/test_cache.py tests/test_unsteady.py tests/test_submission.py tests/test_worker_control.py tests/test_control_canary.py tests/test_control_rpc_pool.py -q
    ;;
  # test.precise-diffusion / retained-energy-and-diffusion
  energy-diffusion)
    exec .venv/bin/python -m scripts.materials.inspect_cartesian_startup --destination .codex-artifacts/precise-diffusion-20260930 --groups mach3-precise-energy mach3-precise-energy-small mach3-diffusion-minimum mach3-diffusion-strict mach3-pressure-updates mach3-pressure-strict mach3-precise-diffusion mach3-fast-diffusion mach3-precise-bounded --comparison-source .codex-artifacts/precise-native-repair-20260930/mach3-precise-initialized/7adafad1-74c2-4093-afa0-953f2432650d/report.json
    ;;
  # test.reference-integrity / primary-source
  reference-source)
    exec .venv/bin/python -c 'import json; from scripts.materials.npl3635_reference import load_reference; reference=load_reference('"'"'tests/fixtures/npl3635/table2.json'"'"','"'"'.codex-artifacts/npl3635-source-20260919/arc-rm-3635.pdf'"'"'); assert reference['"'"'source_artifact_verified'"'"'] and not reference['"'"'campaign_compatible'"'"']; print(json.dumps({'"'"'source_sha256'"'"':reference['"'"'provenance'"'"']['"'"'source_artifact_sha256'"'"'],'"'"'verified'"'"':reference['"'"'source_artifact_verified'"'"'],'"'"'campaign_compatible'"'"':reference['"'"'campaign_compatible'"'"']}))'
    ;;
  # test.precise-reconstruction-study / retained-comparisons
  reconstruction-comparisons)
    exec .venv/bin/python -m scripts.materials.inspect_cartesian_startup --destination .codex-artifacts/precise-reconstruction-20260930 --groups mach3-density-gradients mach3-all-gradients mach3-density-minmod mach3-all-minmod mach3-all-minmod-guarded mach3-precise-pressure --probe-build acoustic-probe-build-r1 --comparison-source .codex-artifacts/precise-native-repair-20260930/mach3-precise-initialized/7adafad1-74c2-4093-afa0-953f2432650d/report.json
    ;;
  # test.progressive-lock-order / campaign-lock-order-and-guards
  campaign-lock-order)
    exec /usr/bin/corepack pnpm --filter @aerodb/db exec vitest run test/campaign-profile-enrollment.test.ts -t 'locks the campaign before|serializes .* with one transaction|does not hold the sweeper state lock|progressive remote dispatch pins mixed terminal|keeps prior-generation stop safety|does not duplicate an expired execution|allows no new work on pause|prioritizes subsonic CFD targets|keeps low precise in-flight retries|requires a persisted exact physical stop'
    ;;
  # test.progressive / compressible
  progressive-compressible)
    exec /home/holyglory/.local/bin/uv run --no-sync -m pytest tests/test_calorics.py tests/test_material_fitting.py tests/test_transport.py tests/test_material_domain.py tests/test_native_thermophysics_verifier.py tests/test_compressible_case.py tests/test_compressible_execution.py tests/test_numerical_canary.py tests/test_images_extra.py tests/test_media_grind_guardrails.py tests/test_cache.py tests/test_warm_boundary_velocity.py -q
    ;;
  # test.sparse-mean-study / frozen-screening
  sparse-mean-screening)
    exec .venv/bin/python -m scripts.materials.screen_sparse_polar_means --sg6051 .codex-artifacts/sg6051-polar-diagnosis-20260930/model.json --native .codex-artifacts/numerics2-native-sg6051-20260930/report.json --cohort .codex-artifacts/history-population-20260919/cohort.json --producing-api .codex-artifacts/production-engine-383b2fc/src/airfoilfoam/api/predictions.py --runs-directory .codex-artifacts/group-conditional-screening-20260930
    ;;
  # test.sparse-mean-study / independent-cohort-screening
  independent-mean-screening)
    exec .venv/bin/python -m scripts.materials.validate_grouped_history_cohort --fit .codex-artifacts/independent-history-cohort-20260920/fit.json --calibration .codex-artifacts/independent-history-cohort-20260920/calibration.json --heldout .codex-artifacts/independent-history-cohort-20260920/heldout.json --pilot .codex-artifacts/history-population-20260919/cohort.json --runs-directory .codex-artifacts/group-conditional-cohort-20260930
    ;;
  # test.progressive / local-steady
  progressive-local-steady)
    exec /home/holyglory/.local/bin/uv run --no-sync -m pytest tests/test_local_steady_convergence.py tests/test_local_steady_startup.py tests/test_local_time_step_smoothing.py tests/test_compressible_case.py tests/test_compressible_execution.py tests/test_oscillating_steady.py tests/test_cache.py tests/test_mach3_failure_reproduction.py tests/test_mach3_startup_fields.py tests/test_mach3_startup_continuation.py -q
    ;;
  # test.progressive / services
  progressive-services)
    exec /usr/bin/corepack pnpm --filter @aerodb/sweeper exec vitest run test/service-lifecycle.test.ts test/progressive-report-service.test.ts test/progressive-evidence-service.test.ts test/progressive-service.test.ts test/progressive-tick.test.ts test/progressive-capabilities.test.ts test/retention-service.test.ts test/progressive-intake-service.test.ts test/progressive-hub-progress-service.test.ts
    ;;
  # test.attempt-server-consumers / stopped-progressive-history
  stopped-history-consumers)
    exec /bin/bash -c 'export PATH="$PWD/.venv/bin:$PATH"; exec /usr/bin/corepack pnpm --filter @aerodb/db exec vitest run test/campaign-profile-enrollment.test.ts -t '"'"'shortens and replays a stopped progressive stage-3 history|republishes current-scope storage-only evidence append-only and remains idempotent [(](accepted|rejected)[)]'"'"' --reporter=default --reporter=junit --outputFile.junit="$DEVCOORDINATOR_DIAGNOSTICS_DIR/report.xml"'
    ;;
  # test.progressive / rejected-media-callback
  rejected-media-callback)
    exec /bin/bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/db test/campaign-profile-enrollment.test.ts -t 'settles a rejected retired-scale callback|refuses rejected callback settlement|authenticates preserved callback bytes|rolls back both rejected callback writes'
    ;;
  # test.progressive / never-started-settlement
  never-started-settlement)
    exec /usr/bin/corepack pnpm --filter @aerodb/db exec vitest run test/campaign-profile-enrollment.test.ts -t 'keeps never-started retry accounting attempt-local|caps repeated never-started submissions|only retries diagnosed infrastructure|requires a persisted exact physical stop'
    ;;
  *)
    printf 'Unknown narrow check: %s\n' "$1" >&2
    exit 64
    ;;
esac
