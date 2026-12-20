"""Require executed JUnit coverage, including cases hidden behind test filters."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET


REQUIRED = {
    "campaign": [
        ("precise-completion-local-fairness-rollback", r"completion-aware precise closes the exact two-angle grid", 1),
        ("precise-completion-ordinary-guards", r"completion-aware precise refuses incomplete, incompatible and guarded remainders", 1),
        ("precise-completion-bounded-cursor", r"completion-aware precise bounds indexed discovery", 1),
        ("precise-completion-registered-refusals", r"completion-aware precise registered dispatch preserves budgets", 1),
        ("precise-completion-measured-turn", r"alternates measured operator-requeued steady repairs", 1),
        ("precise-completion-fast-turn", r"gives required low initial FAST retries", 1),
        ("precise-completion-batch-turn", r"keeps a reserved low initial FAST retry batch", 1),
        ("precise-completion-untouched-fast", r"prioritizes untouched initial fast anchors", 1),
        ("precise-completion-enrollment-barrier", r"inherits priority on new-profile enrollment", 1),
        ("precise-completion-ordinal-fallback", r"claims multiple precise units in order", 2),
        ("precise-completion-full-prefix-fallback", r"preserves candidate-prefix eligibility", 1),
        ("nul-rans", r"ingests native NUL failure diagnostics.*\(stage 2\)", 1),
        ("nul-urans", r"ingests native NUL failure diagnostics.*\(stage 3\)", 1),
        ("aged-polls", r"polls long-unpolled and incremental jobs", 1),
        ("checkpoint-local", r"keeps exact checkpoint ownership.*remote source=false", 1),
        ("checkpoint-remote", r"keeps exact checkpoint ownership.*remote source=true", 1),
        ("effective-stage-lifecycle", r"uses the effective stage for remote", 2),
        ("fast-saved-continuation", r"admits one exact saved-case FAST continuation", 1),
        ("precise-saved-continuation", r"continues one bounded precise full-URANS case", 1),
        ("physical-stop-budget", r"reconciles budget stops without releasing work", 1),
        ("local-admission-settings", r"retains transient cases without spending attempts until the exact engine contract is available", 1),
        ("fast-budget-eligibility", r"reopens only settled FAST budget gaps", 1),
        ("ordinary-attempt-ceiling", r"refuses FAST budget extension with three ordinary attempts", 1),
        ("registered-capabilities", r"progressive remote dispatch composes only after authenticated capabilities", 1),
        ("registered-short-work", r"prefers one complete registered short-work group", 1),
        # Each targeted journey must pass in the enrollment module; another
        # scenario, module, or similarly prefixed/suffixed title cannot replace it.
        ("registered-targeted-short-work-policy",
         r"^test/campaign-profile-enrollment\.test\.ts (?:progressive CPU admission > )?registered targeted short-work-only: signed policy and transitions$", 1),
        ("registered-targeted-short-work-groups",
         r"^test/campaign-profile-enrollment\.test\.ts (?:progressive CPU admission > )?registered targeted short-work-only: complete groups and limits$", 1),
        ("registered-targeted-short-work-rechecks",
         r"^test/campaign-profile-enrollment\.test\.ts (?:progressive CPU admission > )?registered targeted short-work-only: claim and dispatch rechecks$", 1),
        ("registered-targeted-short-work-rho-rechecks",
         r"^test/campaign-profile-enrollment\.test\.ts (?:progressive CPU admission > )?registered targeted short-work-only: claim and dispatch rechecks \(rho only\)$", 1),
        ("registered-targeted-short-work-races",
         r"^test/campaign-profile-enrollment\.test\.ts (?:progressive CPU admission > )?registered targeted short-work-only: activation races$", 1),
        ("durable-stage-coverage", r"keeps campaign coverage tied to stored predictions and each current target scope", 1),
        ("durable-precise-stage", r"opens the precise grid only after bounded fast work closes", 1),
        ("durable-fit-barrier", r"waits for a refreshed fit without starving a different ready campaign", 1),
        ("fast-close-without-prior", r"closes settled fast anchors without a NeuralFoil prior", 2),
        ("exact-remote-dispatch", r"progressive remote dispatch pins one exact request and holds CPU through promise expiry until physical stop$", 1),
        ("marched-remote-worker-submission", r"composes a sequential stage-2 marched multi-AoA remote execution$", 1),
    ],
    "stage-selection": [
        *[(f"catalog-independent-selection-{variant}",
           rf"keeps campaign preselection independent of a large evidence catalog while preserving linked-fit priority \({variant}\)$", 1)
          for variant in ("fresh", "missing-generation-stats")],
        ("physically-stopped-gap", r"settles physically stopped benchmark gaps with exhausted measured angles beside 8,208 open precise units", 1),
        ("immutable-stage-closure", r"appends immutable stage-[23] closure history after the same units are reopened", 2),
    ],
    "settlement": [
        # The retained-evidence case includes cold invalid-only versus valid raw,
        # scoped parity, independent obligations and newer-owner suppression.
        ("cold-history-and-independent-obligations", r"selects closed terminal jobs with retained evidence for classification settlement$", 1),
        ("active-settlement-fairness", r"settles fulfilled and active jobs fairly while expired work keeps arriving$", 1),
        ("active-delivery-priority", r"preserves exact eligible deliveries, active priority, fallback and cumulative-report ordering$", 1),
        ("real-pending-delivery-projection", r"installs the full ordered journal and the real pending-delivery projection on the fresh database$", 1),
        ("bounded-terminal-lane", r"reserves a bounded terminal lane with", 4),
        ("concurrent-late-aliases", r"claims disjoint signed points and reopens every racing late alias across worker connections$", 1),
        ("archive-retry-precedence", r"^test/progressive-delivery-selection\.test\.ts resumes due archive retries and expired claims before untouched work while preserving ownership and deadlines$", 1),
        ("archive-manifest-prefilter-hz", r"^test/progressive-delivery-selection\.test\.ts prefilters archived and manifest-free attempts before archive receipt bodies and classifications at HZ scale$", 1),
    ],
    "unused-checkpoint": [
        ("original-allocation", r"previews read-only, then reuses exactly the original allocation and preserves all evidence and billing", 1),
        ("concurrent-exact-replay", r"serializes concurrent explicit uses into one rearm and one exact replay", 1),
        ("normal-stage-three-claim", r"uses the normal stage-three claim on the original host with a fresh token and the same remaining allowance", 1),
        ("original-source-host", r"derives remote source authority from the original verified source rather than the failed child's host", 1),
        ("local-usability-required", r"requires a separately retained local usability check and refuses an archive-only assertion", 1),
        ("signed-accounting-refusal", r"refuses a correctly signed earlier work report even when the last report and persisted accounting say zero", 1),
        ("checkpoint-caller-limits", r"^test/progressive-unused-checkpoint-rearm\.test\.ts explicit unused cross-host checkpoint recovery > keeps stricter caller limits during recovery and restores settings after preview, refusal, apply and replay$", 1),
        *[(f"legacy-wrong-archive-{owner}",
           rf"^test/progressive-unused-checkpoint-rearm\.test\.ts authenticated legacy destination recovery: wrong-archive-{owner}$", 1)
          for owner in ("attempt", "result", "artifact")],
        ("legacy-positive", r"authenticated legacy destination recovery: positive$", 1),
        ("legacy-rollback", r"authenticated legacy destination recovery: rollback$", 1),
        ("legacy-replayed-live-proof", r"authenticated legacy destination recovery: replayed-live-proof$", 1),
        ("legacy-changed-deployment", r"authenticated legacy destination recovery: changed-deployment$", 1),
        ("legacy-missing-live-proof", r"authenticated legacy destination recovery: missing-live-proof$", 1),
        ("legacy-corrupt-member", r"authenticated legacy destination recovery: corrupt-member$", 1),
        ("legacy-replayed-archive-aad", r"authenticated legacy destination recovery: replayed-archive-aad$", 1),
        ("legacy-changed-generation", r"authenticated legacy destination recovery: changed-generation$", 1),
        ("legacy-source-owner-changed", r"authenticated legacy destination recovery: source-owner-changed$", 1),
        ("legacy-accepted-history", r"authenticated legacy destination recovery: accepted-history$", 1),
        ("legacy-newer-claim", r"authenticated legacy destination recovery: newer-claim$", 1),
        ("legacy-diagnostic-has-work", r"authenticated legacy destination recovery: diagnostic-has-work$", 1),
        ("legacy-different-destination", r"authenticated legacy destination recovery: different-destination$", 1),
        ("legacy-extra-diagnostic", r"authenticated legacy destination recovery: extra-diagnostic$", 1),
        ("legacy-archive-row-only", r"authenticated legacy destination recovery: archive-row-only$", 1),
        ("legacy-lost-live-lease", r"authenticated legacy destination recovery: lost-live-lease$", 1),
    ],
    "ordinary-original": [
        ("isolated-original-owner", r"refuses unpinned, mismatched and shared databases before committing ordinary worker fixtures$", 1),
        ("registered-api-and-signed-pg-custody", r"authenticates ordinary restore through the real registered API and PG custody, refuses changed owners and exact generation drift", 1),
    ],
    "recovery-operations": [
        ("ordinary-real-reader", r"test_ordinary_restore_authenticates_all_members_and_real_restart_reader_without_changing_originals", 1),
        ("ordinary-identical-replay", r"test_ordinary_restore_replay_retains_exact_existing_archive_and_never_fetches_again", 1),
        ("ordinary-corrupt-archive", r"test_ordinary_restore_rejects_corrupted_or_incomplete_archive_without_publication", 3),
        ("ordinary-late-owner", r"test_ordinary_restore_rechecks_late_owner_and_never_overwrites_a_competing_source", 6),
        ("ordinary-malformed-sidecars", r"\btests\.test_ordinary_original_recovery test_ordinary_restore_rejects_malformed_sidecars\[.*\]$", 66),
        ("ordinary-malformed-sidecar-fields", r"\btests\.test_ordinary_original_recovery test_ordinary_restore_rejects_malformed_sidecar_fields\[.*\]$", 170),
        ("ordinary-local-only", r"test_local_proof_refuses_missing_archive_without_implicit_download", 1),
        ("ordinary-leased-proof", r"test_nonce_bound_local_proof_holds_native_owner_until_explicit_release", 4),
        ("proof-wire-coalescing", r"test_proof_wire_preserves_coalesced_frames", 1),
        ("proof-wire-loss", r"test_proof_wire_refuses_eof_or_timeout_before_release", 2),
        ("historical-behavior-preserved", r"test_atomic_registered_original_recovery_preserves_completed_reclaim_and_foreground", 1),
        ("maintenance-missing-lock", r"test_cleanup_and_core_guard_refuse_missing_or_symlinked_deploy_lock", 2),
        ("maintenance-exact-deploy-inode", r"test_core_guard_shares_the_exact_deploy_inode_and_excludes_deployment", 1),
        ("maintenance-large-private-transport", r"test_real_top_level_installer_installs_and_validates_the_solver_core_dropin", 2),
        ("maintenance-reversible-worker-limits", r"test_solver_core_soft_limit_is_inherited_and_reversible_for_the_exact_tree", 1),
        ("maintenance-bounded-prune", r"test_cleanup_bounds_releases_and_staging_without_touching_live_or_fresh_sources", 1),
    ],
    "diagnostics": [
        ("native-codec", r"keeps exact original UTF-8 bytes distinct", 1),
        ("codec-refusal", r"refuses producer-key collisions", 1),
        ("bounded-reconcile", r"more than eight poison failures cannot consume every running-partial slot", 1),
        ("terminal-mirror-signatures", r"^test/progressive-terminal-mirror\.test\.ts (?:.* > )?closes only cutoff-matched, stopped, delivery-settled local ownership \(normalized (?:true, diagnostic true|false, diagnostic (?:false|true))\)$", 3),
        *[(f"terminal-mirror-{guard}",
           rf"^test/progressive-terminal-mirror\.test\.ts (?:.* > )?{re.escape(title)}$", 1)
          for guard, title in (
              ("short-eight-point-heartbeat", "settles independent short diagnostic repeats (eight-point heartbeat)"),
              ("short-five-step-gap", "settles independent short diagnostic repeats (five-step gap)"),
              ("short-heartbeat-join", "settles independent short diagnostic repeats (heartbeat join)"),
              ("short-eight-step-boundary", "settles independent short diagnostic repeats (eight-step boundary)"),
              ("short-nine-step-delivery-refusal", "settles independent short diagnostic repeats (nine-step delivery refusal)"),
              ("short-nine-step-tail-refusal", "settles independent short diagnostic repeats (nine-step tail refusal)"),
              ("maintenance-eight-points-ten-step-gap", "settles independent maintenance diagnostic repeats (eight points, ten-step gap)"),
              ("maintenance-three-points-thirteen-step-gap", "settles independent maintenance diagnostic repeats (three points, thirteen-step gap)"),
              ("maintenance-three-points-sixteen-step-boundary", "settles independent maintenance diagnostic repeats (three points, sixteen-step boundary)"),
              ("maintenance-one-point-seventeen-step-refusal", "settles independent maintenance diagnostic repeats (one point, seventeen-step refusal)"),
              ("maintenance-seventeen-step-delivery-refusal", "settles independent maintenance diagnostic repeats (seventeen-step delivery refusal)"),
              ("completed-results-2", "settles independent completed-result snapshots and staging (results 2)"),
              ("completed-results-3", "settles independent completed-result snapshots and staging (results 3)"),
          )],
    ],
    "authority": [
        ("local-job-filter", r"progressive-cfd-jobs", 1),
        ("remote-admission", r"progressive-remote-admission", 1),
        ("admission-transitions", r"admission-predicate-transitions", 1),
        ("retention-filter", r"closed-progressive-retention", 1),
        *[(name, rf"progressive-parallel-admission\.test\.ts {re.escape(test)}$", 1)
          for name, test in (
              ("parallel-independent-authorization", "starts independent authorization requests without waiting for the first slow response"),
              ("parallel-single-concurrency", "honors the existing configured single-request concurrency"),
              ("parallel-capacity-safety", "retains full-capacity and safety holds before issuing any request"),
              ("parallel-assignment-capacity", "does not exceed remote capacity while filling assignment batches"),
              ("parallel-weighted-headroom", "shapes parallel one-slot and four-slot starts to exact headroom at the 96-slot cap"),
              ("parallel-unaffordable-prefix", "passes unaffordable assignment prefixes without authorizing or resizing them"),
              ("parallel-invalid-weights", "withholds authorization for invalid slot weights while affordable siblings progress"),
              ("parallel-overlapping-intake", "shares overlapping intake passes while their exact weighted starts await authorization"),
              ("parallel-rejected-stop", "queues rejected starts without waiting for a blocked stop endpoint or claiming stop proof"),
              ("parallel-stale-assignment", "continues past stale assignment cleanup to reach later fresh assignments"),
              ("parallel-tick-bound", "applies the default per-tick admission bound across assignment batches"),
              ("parallel-smaller-budget", "respects a smaller per-tick budget before issuing any start requests"),
          )],
    ],
    "registered-retention": [
        ("registered-volume-readers", r"retires an unstaged native report through its independent hub generation and both registered volume readers", 2),
        ("registered-shared-objects", r"restores both shared hub objects on HZ and keeps only referenced SQL payloads", 2),
    ],
    "restart-retention": [
        ("exact-worker-custody", r"authenticates exact worker ownership and requests only checkpoint stripping", 1),
        ("complete-receipts", r"requires the complete validated set even when only one receipt is reported unknown", 1),
        ("registered-owner-wire", r"registered-retention-owner", 1),
    ],
    "media": [
        ("persistent-media-repair", r"media-repair\.test", 1),
        ("media-worker-policy", r"media-repair-worker-policy", 1),
        *[(f"full-repaired-precalc-{origin}", rf"publishes only the exact repaired original-sweep FULL, with independently accepted PRECALC \(remote PRECALC={origin}\)$", 1)
          for origin in ("false", "true")],
        *[(f"full-repaired-proof-{group}", rf"refuses original-sweep FULL publication after exact {group} proof changes$", 1)
          for group in ("lineage", "evidence", "ownership")],
        ("steady-first-repair-public-journey", r"recovers unclassified ingested precise steady evidence through first archive media repair and regular stable-ID public reads$", 1),
        ("steady-review-contention-replay", r"retries precise steady publication after real review-lock contention without rerendering or changing solver allowances$", 1),
        *[(f"steady-archived-source-{scenario}", rf"requires authenticated archived signed steady sources prepared before publication \({re.escape(scenario)}\)$", 1)
          for scenario in ("prepared", "missing-reader", "corrupt-bytes")],
        *[(f"steady-hold-{scenario}", rf"keeps unproved steady precise evidence distinct and grants no URANS allowance \({re.escape(scenario)}\)$", 1)
          for scenario in ("missing", "malformed", "coefficient-mismatch", "legacy-absent")],
        *[(f"steady-classification-{scenario}", rf"bounds ingested steady classification to current unowned scope \({re.escape(scenario)}\)$", 1)
          for scenario in ("old-plan", "old-epoch", "new-owner", "newer-attempt")],
        *[(f"steady-publication-{scenario}", rf"refuses exact steady recovery after guarded proof changes and retains evidence \({re.escape(scenario)}\)$", 1)
          for scenario in ("missing-media", "wrong-media", "exclude", "defer", "old-plan", "old-epoch", "newer-raw", "newer-attempt",
                           "new-owner", "competing-promise", "live-ingestion", "wrong-condition", "wrong-target", "wrong-recipe", "changed-signed-request",
                           "revoked-sender", "unsigned-source", "wrong-receipt", "missing-stop", "changed-stop", "wrong-archive-generation",
                           "missing-archive-member", "changed-hold", "stale-classification", "public-disqualification")],
    ],
    "transfer-close": [
        ("transfer-original-identity", r"^test/remote-evidence-upload\.test\.ts uploads exact tar\.zst bytes through an opaque capability without credentials$", 1),
        ("transfer-resume-range", r"^test/remote-evidence-upload\.test\.ts resumes at the exact committed byte and rejects local size drift$", 1),
        ("transfer-redirect-refusal", r"^test/remote-evidence-upload\.test\.ts rejects redirects and never follows the capability to another host$", 1),
        *[(f"transfer-early-http-{recovery}",
           rf"^test/remote-evidence-upload\.test\.ts closes a live file before querying upload status after an early HTTP response \({recovery}\)$", 1)
          for recovery in ("completed", "resume")],
        ("transfer-early-completed-false", r"^test/remote-evidence-upload\.test\.ts closes an early completed request before returning \(partial=false\)$", 1),
        ("transfer-early-completed-true", r"^test/remote-evidence-upload\.test\.ts closes an early completed request before returning \(partial=true\)$", 1),
        ("transfer-range-boundary", r"^test/remote-evidence-upload\.test\.ts closes every early 308 range before opening the next exact range$", 1),
        ("transfer-failed-range-early-503", r"^test/remote-evidence-upload\.test\.ts closes the failed range before a status query can certify completion: early-503$", 1),
        ("transfer-failed-range-throw-before-open", r"^test/remote-evidence-upload\.test\.ts closes the failed range before a status query can certify completion: throw-before-open$", 1),
        ("transfer-terminal-redirect", r"^test/remote-evidence-upload\.test\.ts closes an unconsumed terminal request without relaxing authority: redirect$", 1),
        ("transfer-terminal-lease-abort", r"^test/remote-evidence-upload\.test\.ts closes an unconsumed terminal request without relaxing authority: lease-abort$", 1),
        ("transfer-pending-open", r"^test/owned-readable\.test\.ts joins a pending open and makes cleanup idempotent$", 1),
        ("transfer-read-error", r"^test/owned-readable\.test\.ts keeps a source read error observable while cleanup closes the descriptor$", 1),
        ("transfer-multipart-false", r"^test/owned-readable\.test\.ts closes the inner file before its multipart wrapper completes \(failure=false\)$", 1),
        ("transfer-multipart-true", r"^test/owned-readable\.test\.ts closes the inner file before its multipart wrapper completes \(failure=true\)$", 1),
        ("transfer-pinned-200-false", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle when the hub answers before consuming the page \(200, partial=false\)$", 1),
        ("transfer-pinned-503-false", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle when the hub answers before consuming the page \(503, partial=false\)$", 1),
        ("transfer-pinned-200-true", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle when the hub answers before consuming the page \(200, partial=true\)$", 1),
        ("transfer-pinned-503-true", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle when the hub answers before consuming the page \(503, partial=true\)$", 1),
        ("transfer-pinned-error-transport", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle and preserves a transport error without an unhandled stream error$", 1),
        ("transfer-pinned-error-abort", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle and preserves a abort error without an unhandled stream error$", 1),
        ("transfer-pinned-error-source", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle and preserves a source error without an unhandled stream error$", 1),
        ("transfer-pinned-error-pending-source", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle and preserves a pending-source error without an unhandled stream error$", 1),
        ("transfer-pinned-error-receipt", r"^test/report-archive-broker-client\.test\.ts closes its pinned FileHandle and preserves a receipt error without an unhandled stream error$", 1),
        ("transfer-multipart-retry", r"^test/remote-solver-validation\.test\.ts remote solver push validation regressions > persists a failed point delivery and retries only undelivered results$", 1),
    ],
    "media-uploads": [
        ("upload-discovery-eligibility", r"^test/retention\.test\.ts media upload discovery > matches legacy eligibility for mixed identities and preserves every existing storage row$", 1),
        ("upload-discovery-ordering", r"^test/retention\.test\.ts media upload discovery > keeps stable oldest-first limits, duplicate-content identities and late old arrivals without skips$", 1),
        ("upload-discovery-conflict", r"^test/retention\.test\.ts media upload discovery > ignores an insert conflict without resetting the competing upload or skipping the next candidate$", 1),
        ("media-storage-generation", r"^test/media-object-store\.test\.ts result media object storage > uses create-only upload and verifies the pinned generation to EOF on retries$", 1),
        ("media-storage-corruption", r"^test/media-object-store\.test\.ts result media object storage > rejects a pre-existing object whose bytes do not match its content address$", 1),
        ("media-storage-path", r"^test/media-object-store\.test\.ts result media object storage > never resolves a local reclaim key outside managed media roots$", 1),
    ],
    "engine": [
        ("steady-replay-opt-in", r"\btests\.test_archive_reduction test_archive_real_producer_shape_requires_explicit_full_revalidation\[(?:False|True)\]$", 2),
        ("steady-replay-member-locks", r"\btests\.test_archive_reduction test_archive_coefficient_sources_keep_bytes_and_release_leases\[(?:False|True)-(?:1|2|12)\]$", 6),
        ("steady-replay-existing-urans", r"\btests\.test_archive_reduction test_archive_true_urans_marker_preserves_the_independent_path\[.*\]$", 2),
        ("steady-replay-declaration", r"\btests\.test_archive_reduction test_archive_steady_equivalent_refuses_incompatible_declarations\[.*\]$", 55),
        ("steady-replay-ownership", r"\btests\.test_archive_reduction test_archive_steady_equivalent_requires_the_exact_owner_context\[.*\]$", 6),
        ("steady-replay-tier", r"\btests\.test_archive_reduction test_archive_steady_equivalent_does_not_expand_to_other_tiers\[.*\]$", 2),
        ("steady-replay-raw-proof", r"\btests\.test_archive_reduction test_archive_steady_equivalent_requires_raw_same_case_proof\[.*\]$", 28),
        ("steady-replay-science", r"\btests\.test_archive_reduction test_archive_steady_equivalent_metadata_never_replaces_raw_science\[.*\]$", 11),
        ("steady-replay-authentication", r"\btests\.test_archive_reduction test_archive_steady_equivalent_never_bypasses_official_authentication\[.*\]$", 6),
        ("steady-replay-method", r"\btests\.test_archive_reduction test_archive_explicit_rans_method_cannot_claim_unsteady_urans$", 1),
        ("combined-continuation-budget", r"\btests\.test_frame_track test_continuation_budget_stop_grades_retained_periods_honestly\[(?:7200|21600)\]$", 2),
        ("live-observation-state", r"\btests\.test_continuation test_stage_continuation_copies_state_and_locates_restart$", 1),
        ("archived-observation-state", r"\btests\.test_continuation test_archived_continuation_preserves_exact_transient_start_marker$", 1),
        ("full-observation-measured-cost", r"\btests\.test_no_shedding_urans test_full_tentative_period_observes_steady_horizon_with_measured_cost\[.*\]$", 12),
        ("full-observation-affordability", r"\btests\.test_no_shedding_urans test_full_observation_requires_useful_affordable_progress\[.*\]$", 11),
        ("full-observation-terminal-guards", r"\btests\.test_no_shedding_urans test_full_observation_preserves_terminal_and_periodic_guards\[.*\]$", 22),
        ("full-observation-single-chunk", r"\btests\.test_no_shedding_urans test_full_observation_partial_chunk_is_not_retried\[.*\]$", 5),
        ("resume-origin-first-step", r"\btests\.test_no_shedding_urans test_full_resume_first_call_uses_saved_clock_and_real_grade\[.*\]$", 6),
        ("resume-first-step-refusals", r"\btests\.test_no_shedding_urans test_full_resume_refuses_unjustified_first_observation\[.*\]$", 11),
        ("resume-clock-streaming", r"\btests\.test_no_shedding_urans test_full_resume_streams_solver_log_with_independent_bounds\[.*\]$", 5),
        ("resume-used-marker", r"\btests\.test_no_shedding_urans test_full_resume_partial_observation_keeps_marker_and_failed_grade$", 1),
        ("resume-clock-required", r"\btests\.test_no_shedding_urans test_full_resume_without_clock_preserves_only_existing_small_acquisition\[.*\]$", 2),
        ("resume-archive-clock", r"\btests\.test_continuation test_archived_continuation_restores_recovery_provenance_and_exact_solver_clock$", 1),
        ("resume-clock-path", r"\btests\.test_continuation test_archived_continuation_clock_cannot_escape_selected_trajectory\[.*\]$", 3),
        ("resume-fidelity-rung", r"\btests\.test_continuation test_staged_numerical_recovery_keeps_recorded_active_rung\[.*\]$", 2),
        ("resume-cumulative-limit", r"\btests\.test_continuation test_full_resume_cannot_reset_cumulative_clean_cycle_limit$", 1),
        ("resume-tail-limit", r"\btests\.test_continuation test_full_resume_corrective_tail_only_uses_remaining_measured_period$", 1),
        ("resume-selected-trajectory", r"\btests\.test_continuation test_execute_job_selected_trajectory_reaches_solver_grade_and_publication\[.*\]$", 6),
        ("compressible-live-archives", r"test_compressible_continuation_preserves_original_restart_inputs", 18),
        ("missing-original-inputs", r"test_compressible_continuation_rejects_missing_original_restart_inputs", 34),
        ("incomplete-fields", r"test_compressible_continuation_rejects_incomplete_checkpoint_fields", 6),
        ("wrong-case-solver", r"test_compressible_continuation_rejects_wrong_case_solver", 12),
        ("missing-solver-intent", r"test_continuation_never_infers_solver_intent_from_case_properties", 6),
        ("unchanged-physical-stage", r"test_compressible_continuation_rejects_changed_stage_or_energy_recipe", 8),
        ("actual-resume-and-history", r"test_resume_restarts_from_latest_time_and_merges_both_segments", 4),
        ("shared-case-budget", r"test_initialization_retries_and_transient_share_one_budget", 1),
        ("compressible-dictionaries", r"test_compressible_case", 1),
        ("compressible-execution", r"test_compressible_execution", 1),
        ("march-stop", r"test_march_guard", 1),
        ("steady-hold-resume", r"test_rans_hold_continuation", 1),
        ("precise-mpi-publication", r"test_precise_mpi_spent_solver_deadline_publishes_restart_without_more_solver_time", 8),
        ("precise-mpi-output-size", r"\btests\.test_continuation test_precise_mpi_publication_scales_only_with_complete_common_output\[.*\]$", 5),
        ("precise-mpi-output-proof", r"\btests\.test_continuation test_precise_mpi_publication_counts_only_distinct_evolved_complete_common_times\[.*\]$", 5),
        ("precise-mpi-proof-deadline", r"\btests\.test_continuation test_precise_mpi_publication_proof_consumes_allowance_and_obeys_deadlines\[.*\]$", 3),
        ("precise-mpi-native-fields", r"test_precise_mpi_publication_requires_complete_matching_rank_and_root_fields", 20),
        ("precise-mpi-publication-failure", r"test_precise_mpi_independent_publication_failure_never_claims_continuation", 4),
        ("precise-mpi-outer-deadline", r"test_precise_mpi_publication_never_extends_explicit_infrastructure_deadline", 4),
        ("precise-mpi-cancellation", r"test_precise_mpi_publication_preserves_cancellation", 7),
        ("healthy-mpi-timing", r"test_healthy_precise_mpi_keeps_its_existing_shared_timing", 2),
        ("fast-mpi-budget", r"test_fast_and_unbudgeted_mpi_keep_the_original_shared_deadline", 4),
        ("serial-scope", r"test_precise_serial_does_not_acquire_an_mpi_publication_stage", 1),
        ("precise-march-policy", r"test_precise_mpi_march_stop_keeps_signal_policy_and_requires_saved_rank_fields", 1),
        ("precise-mpi-streamed-fields", r"test_precise_mpi_streams_every_selected_restart_field_without_rereading_116_older_times", 2),
        ("march-remaining-physical-budget", r"test_pipeline_march_marker_uses_remaining_physical_case_budget", 6),
        ("short-mpi-march-checkpoint", r"test_short_mpi_march_stop_before_first_scheduled_write_requires_real_checkpoint", 16),
    ],
    "engine-evidence": [
        ("retained-originals", r"test_retention", 1),
        ("authenticated-archive-api", r"test_evidence_archive_verify_api", 1),
    ],
}


# Every R14 variant must execute in its owning module. A different dialect,
# failure mode, angle, or unrelated test cannot replace a missing pass.
_force_filenames = ("coefficient.dat", "coefficient_0.dat", "forceCoeffs.dat", "forceCoeffs_0.dat")
_force_stems = ("coefficient", "forceCoeffs")
R14 = [
    ("engine", "marched-initializer", "tests.test_ladder_gate_regression",
     "test_marched_initializer_caps_cold_and_warm_without_changing_transient[{variant}]",
     ("True-3000-None-600-600", "True-3000-1200-600-1200", "True-3000-1200-None-1200",
      "True-400-None-600-400", "True-3000-None-None-3000", "False-3000-1200-600-3000",
      "precalc-explicit-init-worker-cap", "precalc-explicit-init-no-worker-cap", "precalc-short-profile",
      "precalc-primary-rans-uncapped", "precalc-single-angle", "precalc-repeated-angle",
      "precalc-default-skips-duplicate-initializer")),
    ("engine", "precalc-transients", "tests.test_ladder_gate_regression",
     "test_default_precalc_march_launches_real_per_angle_transients_and_archives[{variant}]",
     tuple(f"{fidelity}-{case}" for fidelity in ("precalc", "full")
           for case in ("successful-initializers", "watchdog-fallback", "sigfpe-fallback", "native-rank-sigfpe-fallback"))),
    ("engine", "precalc-prior-generations", "tests.test_ladder_gate_regression",
     "test_default_precalc_march_refuses_prior_generations_without_mutation[{variant}]",
     tuple(f"{fidelity}-{case}" for fidelity in ("precalc", "full")
           for case in ("root-time", "rank-time", "collated-rank-time", "root-force-history", "transient-time", "angle-evidence"))),
    ("engine", "precalc-next-angle-contamination", "tests.test_ladder_gate_regression",
     "test_default_precalc_march_refuses_contamination_before_next_angle[{variant}]",
     ("root-force-history", "next-transient-time", "next-angle-evidence", "rank-time")),
    ("engine", "precalc-failed-evidence", "tests.test_ladder_gate_regression",
     "test_default_precalc_march_keeps_failed_evidence_ineligible[{variant}]",
     tuple(f"{fidelity}-{case}" for fidelity in ("precalc", "full")
           for case in ("mpi136", "isolation-collision", "sparse-frames"))),
    ("engine", "watchdog-marker", "tests.test_divergence_watchdog", "test_check_and_condemn_kills_case_and_writes_truthful_marker[{variant}]", _force_filenames),
    ("engine", "watchdog-stale", "tests.test_divergence_watchdog", "test_stale_coefficient_segments_are_ignored[{variant}]", _force_filenames),
    ("engine", "watchdog-restart", "tests.test_divergence_watchdog", "test_watchdog_restart_generation_resets_verdict_and_never_borrows_old[{variant}]", _force_stems),
    ("engine", "progress-mtime", "tests.test_media_grind_guardrails", "test_newest_progress_file_mtime_tracks_coeffs_frames_and_vtus[{variant}]", _force_filenames),
    ("engine", "progress-case", "tests.test_media_grind_guardrails", "test_active_case_progress_mtime_is_targeted_and_never_invented[{variant}]", _force_filenames),
    ("engine", "progress-restart", "tests.test_media_grind_guardrails", "test_runtime_progress_follows_numbered_restart_without_borrowing_old[{variant}]", _force_stems),
    ("engine", "progress-names", "tests.test_media_grind_guardrails", "test_progress_ignores_noncanonical_numbered_names_and_unrelated_paths[{variant}]", _force_stems),
    ("engine", "progress-links", "tests.test_media_grind_guardrails", "test_progress_readers_never_follow_symlink_escapes[{variant}]",
     tuple(f"{escape}-{stem}" for escape in ("file", "segment", "ancestor", "case") for stem in _force_stems)),
    ("engine", "march-marker", "tests.test_march_guard", "test_heartbeat_stops_hopeless_case_and_spares_healthy_and_unarmed[{variant}]", _force_filenames),
    ("engine", "march-restart", "tests.test_march_guard", "test_heartbeat_march_restart_generation_resets_sampling[{variant}]", _force_stems),
    ("engine", "cold-retry", "tests.test_compressible_execution", "test_failed_steady_cold_retry_preserves_bytes_before_starting_clean[{variant}]",
     tuple(f"{marched}-{failure}" for marched in (False, True) for failure in (
         "nonzero", "timeout", "seal", "verify", "layout-links", "already-upwind", "outer-seal", "outer-verify",
         "cleanup-interrupt", "loose-extra", "inner-corrupt", "remote-failure")) + ("False-material",)),
    *[("engine", guard, "tests.test_rans_hold_continuation", name, ("",)) for guard, name in (
        ("hold-generations", "test_force_files_choose_one_numeric_generation_and_keep_continuations"),
        ("hold-ambiguous", "test_force_files_fail_closed_on_invalid_or_ambiguous_newest"),
        ("hold-overlap", "test_force_files_skip_nonfinite_and_overlapping_segment_starts"),
    )],
    *[("engine", guard, "tests.test_archive_reduction", name, ("",)) for guard, name in (
        ("archive-generations", "test_archive_coefficient_members_select_only_the_current_generation"),
        ("archive-ambiguous", "test_archive_coefficient_members_refuse_ambiguous_numeric_generations"),
        ("archive-no-fallback", "test_archive_reduction_does_not_fall_back_to_an_older_generation"),
    )],
    *[("engine-evidence", guard, "tests.test_retention", name, ("",)) for guard, name in (
        ("retained-generation", "test_preserved_solver_samples_current_force_coefficient_generation"),
        ("retained-originals", "test_closed_historical_raw_reclaims_only_after_whole_job_proof_and_restores_original_urls"),
    )],
    ("engine-evidence", "retained-measurement", "tests.test_retained_polar_measurement",
     "test_replays_canonical_over_budget_steady_suffix_and_rejects_tampering", ("",)),
    *[("force-core", guard, "test/rans-hold-certificate-contract.test.ts", name, ("",)) for guard, name in (
        ("core-dialects", "detects newest classic-plus-numbered force files per nested case and dialect"),
        ("core-metadata", "fails closed on duplicate numeric generations while ignoring malformed paths and metadata"),
        ("core-classification", "makes the path bit reject steady RANS without changing URANS"),
    )],
    ("force-cache", "atomic-refresh", "test/polar-cache-atomicity.test.ts", "rejects ambiguous raw RANS force generations in both attempt and result refreshes", ("",)),
    ("force-fit", "archived-fit", "test/progressive-fit-archived-evidence.test.ts", "rebuilds and historically replays a receipt-bearing fitted history across shorten and restore", ("",)),
    ("force-fit", "over-budget-fit", "test/progressive-fit-archived-evidence.test.ts",
     "derives and replays a complete over-budget steady history joint fit", ("",)),
    ("force-precalc", "precalc-numbered", "test/precalc-continuation-progress.test.ts",
     "accepts the exact numbered retained coefficient dialect {variant}", ("coefficient_0.dat", "forceCoeffs_0.dat")),
    ("force-precalc", "precalc-malformed", "test/precalc-continuation-progress.test.ts",
     "does not restart from malformed coefficient member {variant}", ("coefficient_0.dat.bak", "forceCoeffs_1.0.dat")),
    ("campaign", "fit-settlement", "test/campaign-profile-enrollment.test.ts", "excludes ambiguous RANS forces from fits and settlement before reclassification ({variant})",
     ("2/false/accepted", "2/true/needs_urans", "3/false/accepted")),
    ("campaign", "withdrawal", "test/campaign-profile-enrollment.test.ts",
     "withdraws ambiguous RANS force generations from exact classifications and live fits ({variant})",
     ("accepted", "needs_urans", "rejected", "unclassified", "superseded_by_urans")),
    ("campaign", "withdrawal-archive", "test/campaign-profile-enrollment.test.ts",
     "withdraws ambiguous RANS force generations after history shortening while preserving the original archive and proof", ("",)),
    ("campaign", "withdrawal-plan", "test/campaign-profile-enrollment.test.ts",
     "withdraws ambiguous RANS force generations only from an unchanged reviewed plan and refuses live, modified or resolved sources", ("",)),
    ("campaign", "withdrawal-mirror", "test/campaign-profile-enrollment.test.ts",
     "withdraws ambiguous RANS force generations on a standalone unqualified HZ mirror with exact CAS (selected={variant})", ("true", "false")),
    ("campaign", "retired-scale-callback", "test/campaign-profile-enrollment.test.ts",
     "settles a rejected retired-scale callback before a fresh V2 withdrawal and ordinary RANS retry ({variant} inputs)",
     ("current", "pre-5b0fb88d")),
    ("authority", "interpretation", "test/result-interpretations-rans-hold.test.ts", "rejects conflicting final RANS force generations with a {variant} hold certificate", ("present", "missing", "omitted")),
    ("authority", "interpretation-continuation", "test/result-interpretations-rans-hold.test.ts", "keeps a legitimate RANS continuation with conflicts only in an earlier directory eligible", ("",)),
    ("authority", "retained-solver", "test/closed-progressive-retention.test.ts",
     "keeps an unreported solver readable and records only its signed siblings as released (linked continuation {variant})", ("false", "true")),
]
for _profile, _guard, _module, _name, _variants in R14:
    for _variant in _variants:
        REQUIRED.setdefault(_profile, []).append((
            f"r14-{_guard}" + (f"-{_variant}" if _variant else ""),
            rf"^{re.escape(_module)} (?:.* > )?{re.escape(_name.format(variant=_variant))}$", 1,
        ))
REQUIRED["campaign"].append((
    "r14-withdrawal",
    r"^test/campaign-profile-enrollment\.test\.ts (?:.* > )?withdraws ambiguous RANS force generations(?: .*)?$", 1,
))


def required_cases(profile: str, *, evidence_supplied: bool | None = None):
    required = list(REQUIRED[profile])
    # The engine runner resolves the optional home directory before pytest and
    # exports it to both consumers. Supplied evidence requires an actual pass.
    if evidence_supplied is None:
        evidence_supplied = bool(os.environ.get("XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR"))
    if profile == "engine" and evidence_supplied:
        required.append(("full-observation-private-replay",
                         r"\btests\.test_no_shedding_urans test_full_observation_retained_real_prefix$", 1))
        # Distinguish each real angle from repeats, substitutes and skips.
        for angle in (-2, -1, 0, 1):
            required.append((f"steady-replay-private-{angle}",
                             rf"\btests\.test_archive_reduction test_full_observation_retained_s3025_archives\[{angle}\]$", 1))
    return required


def evaluate_coverage(profile: str, root: ET.Element | None, *,
                      evidence_supplied: bool | None = None, parse_error: str | None = None):
    """Evaluate a parsed JUnit root without starting another Python process.

    The returned tuple is ``(coverage_xml_root, summary, return_code)``. The
    CLI still owns report parsing and writing; the driver contract uses this
    function for its high-cardinality fixture matrix so each case keeps an
    isolated fresh root without paying process-startup cost.
    """
    required = required_cases(profile, evidence_supplied=evidence_supplied)
    passed = set()
    skipped = []
    if root is not None:
        for case in root.iter("testcase"):
            if case.find("skipped") is not None:
                skipped.append(" ".join((case.get("classname", ""), case.get("name", ""))))
            if not any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
                passed.add(" ".join((case.get("classname", ""), case.get("name", ""))))
    rows = [(name, minimum, sorted(case for case in passed if re.search(pattern, case)))
            for name, pattern, minimum in required]
    if profile == "settlement":
        rows.append(("settlement-no-skips", 1, [] if skipped else ["All reported settlement cases executed"]))
    missing = [name for name, minimum, matches in rows if len(matches) < minimum]
    suite = ET.Element("testsuite", name=f"required recovery coverage: {profile}",
                       tests=str(len(rows)), failures=str(len(missing)))
    for name, minimum, matches in rows:
        case = ET.SubElement(suite, "testcase", classname="required-recovery-coverage", name=name)
        if len(matches) < minimum:
            failure = ET.SubElement(case, "failure", message=f"Required {minimum} executed passes; found {len(matches)}")
            failure.text = parse_error or "Required regression was absent, skipped, or failed. Inspect report.xml."
        ET.SubElement(case, "system-out").text = json.dumps({"matched_passes": len(matches), "examples": matches[:4]})
    summary = {"profile": profile, "required_coverage_passed": not missing,
               "missing": missing, "observed_passed_tests": len(passed)}
    return suite, summary, (1 if missing else 0)


def main() -> int:
    profile, report_name = sys.argv[1:]
    report = Path(report_name)
    root = None
    parse_error = None
    try:
        if report.stat().st_size > 16 * 1024 * 1024:
            raise ValueError("JUnit report exceeds coverage-reader bound")
        root = ET.parse(report).getroot()
    except (OSError, ValueError, ET.ParseError) as error:
        parse_error = str(error)
    suite, summary, status = evaluate_coverage(profile, root, parse_error=parse_error)
    ET.ElementTree(suite).write(report.with_name("coverage.xml"), encoding="utf-8", xml_declaration=True)
    print(json.dumps(summary))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
