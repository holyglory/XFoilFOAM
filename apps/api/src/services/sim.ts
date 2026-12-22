import { pointStage } from "../public-point-timing";
import {
  canonicalAoa,
  FRAME_TRACK_PERIOD_EPSILON,
  parseNoSheddingCertificate,
  type FieldId,
  type FieldMedia,
  type FrameTrackDetail,
  type SimulationDetail,
  type SteadyHistoryDetail,
  type UransVerifyDetail,
} from "@aerodb/core";
import {
  FRAME_IMAGE_ARTIFACT_KIND,
  parseFrameTrack,
  parsePointFidelity,
  parseSteadyHistory,
} from "@aerodb/engine-client";
import {
  airfoils,
  boundaryConditions,
  flowConditions,
  forceHistory,
  fieldColorScales,
  mediums,
  type Result,
  resultAttempts,
  resultClassifications,
  resultMedia,
  RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER,
  resultMediaStorageBindings,
  resultMediaStorageUploads,
  results,
  simulationPresetRevisions,
  simulationPresets,
  simUransVerifyQueue,
  solverEvidenceArtifacts,
  activeReviewVerdict,
  crossedWallSql,
  requestedOrderEligibleSql,
} from "@aerodb/db";
import type { SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import { and, desc, eq, getTableColumns, inArray, isNull, sql } from "drizzle-orm";

import { db } from "../db";
import {
  currentRenderManifest,
  exactAttemptManifest,
  remoteRenderAuthorities,
} from "../render-target";
import { mediaStore, resultMediaUrl } from "../media-store";
import { readStoredForceHistory } from "../solver-history-reader";
import { readSelectedAttemptDetailFields } from "../selected-attempt-detail-fields";
import { publicSimAttemptVisibleSql } from "./sim-attempt";
import { retainedAttemptArtifactUrl, retainedAttemptContourMedia } from "../retained-attempt-contour-reader";

type ReviewDisclosure = {
  verdict: "exclude";
  note: string | null;
  reviewer: string;
  at: string;
};
type SimulationDetailWithReview = SimulationDetail & {
  review?: ReviewDisclosure;
};

function finiteStored(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

const ENGINE_TO_FIELD: Record<string, FieldId> = {
  velocity_magnitude: "velocity_magnitude",
  velocity_x: "velocity_x",
  velocity_y: "velocity_y",
  pressure: "pressure",
  pressure_coefficient: "pressure_coefficient",
  vorticity: "vorticity",
  turbulent_kinetic_energy: "turbulent_kinetic_energy",
  turbulent_viscosity: "turbulent_viscosity",
};

function snapshotParts(snapshot: SimulationSetupSnapshot | undefined) {
  if (!snapshot) return null;
  const legacy = snapshot as unknown as {
    operating?: {
      mediumName: string;
      speedMps: number;
      referenceChordM: number;
      temperatureK: number;
      pressurePa: number;
      density?: number;
      dynamicViscosity?: number;
      kinematicViscosity?: number;
      mach?: number | null;
    };
    mesh?: {
      mesher: string;
      farfieldRadiusChords: number;
      wakeLengthChords: number;
      nSurface: number;
      nRadial: number;
      nWake: number;
      targetYPlus: number;
      spanChords: number;
    };
  };
  return {
    mediumName: snapshot.flowState?.mediumName ?? legacy.operating?.mediumName,
    speedMps: snapshot.flowState?.speedMps ?? legacy.operating?.speedMps,
    referenceChordM:
      snapshot.referenceGeometry?.referenceLengthM ??
      legacy.operating?.referenceChordM,
    temperatureK:
      snapshot.flowState?.temperatureK ?? legacy.operating?.temperatureK,
    pressurePa: snapshot.flowState?.pressurePa ?? legacy.operating?.pressurePa,
    density: snapshot.flowState?.density ?? legacy.operating?.density,
    dynamicViscosity:
      snapshot.flowState?.dynamicViscosity ??
      legacy.operating?.dynamicViscosity,
    kinematicViscosity:
      snapshot.flowState?.kinematicViscosity ??
      legacy.operating?.kinematicViscosity,
    mach: snapshot.flowState?.mach ?? legacy.operating?.mach,
    mesh: snapshot.mesh ?? legacy.mesh,
  };
}

// Do not transfer an attempt manifest or a different generation's result
// histories to the API just to open a point. Preserve the original nested
// values, including nulls. The projector applies its usual alias precedence.
type DetailAttempt = Omit<typeof resultAttempts.$inferSelect, "evidencePayload"> & { detailPayload: unknown };
const { evidencePayload, ...attemptDetailColumns } = getTableColumns(resultAttempts);
const selectedDetailColumns = {
  result: {
    ...getTableColumns(results),
    frameTrack: sql<null>`NULL`,
    steadyHistory: sql<null>`NULL`,
  },
  attempt: {
    ...attemptDetailColumns,
    detailPayload: sql`CASE WHEN ${resultAttempts.evidenceArchiveId} IS NULL THEN (
      WITH doc AS MATERIALIZED (SELECT ${evidencePayload} || '{}'::jsonb AS value)
      SELECT jsonb_build_object(
        'frame_track',value->'frame_track', 'frameTrack',value->'frameTrack',
        'steady_history',value->'steady_history', 'steadyHistory',value->'steadyHistory', 'fidelity',value->'fidelity',
        'no_shedding_certificate',value->'no_shedding_certificate', 'noSheddingCertificate',value->'noSheddingCertificate')
      FROM doc) END`.mapWith(evidencePayload),
  },
};

type SelectedDetailResult = Result & { selectedAttempt: DetailAttempt; noSheddingCertificate: unknown };

/** The result owns the physical cell. The public or admin selector chooses
 * the attempt that supplies the solver outputs and provenance. */
async function selectedResultProjection(
  result: Result,
  attempt: DetailAttempt,
): Promise<SelectedDetailResult> {
  const payload = await pointStage("attemptFields", readSelectedAttemptDetailFields(db, attempt));
  return {
    ...result,
    selectedAttempt: attempt,
    status: attempt.status,
    source: attempt.source,
    regime: attempt.regime,
    cl: attempt.cl,
    cd: attempt.cd,
    cm: attempt.cm,
    clCd: attempt.clCd,
    clStd: attempt.clStd,
    cdStd: attempt.cdStd,
    cmStd: attempt.cmStd,
    stalled: attempt.stalled,
    unsteady: attempt.unsteady,
    converged: attempt.converged,
    finalResidual: attempt.finalResidual,
    iterations: attempt.iterations,
    yPlusAvg: attempt.yPlusAvg,
    yPlusMax: attempt.yPlusMax,
    nCells: attempt.nCells,
    firstOrderFallback: attempt.firstOrderFallback,
    strouhal: attempt.strouhal,
    error: attempt.error,
    qualityWarnings: attempt.qualityWarnings,
    frameTrack: payload.frame_track ?? payload.frameTrack ?? null,
    noSheddingCertificate: payload.no_shedding_certificate ?? payload.noSheddingCertificate,
    fidelity: typeof payload.fidelity === "string" ? payload.fidelity : null,
    steadyHistory: payload.steady_history ?? payload.steadyHistory ?? null,
    simJobId: attempt.simJobId,
    engineJobId: attempt.engineJobId,
    engineCaseSlug: attempt.engineCaseSlug,
    solvedAt: attempt.solvedAt,
  };
}

type EvidenceRow = typeof solverEvidenceArtifacts.$inferSelect;

function frameIndexOf(row: EvidenceRow): number | null {
  const meta = (row.metadata ?? {}) as Record<string, unknown>;
  if (typeof meta.frameIndex === "number" && Number.isInteger(meta.frameIndex))
    return meta.frameIndex;
  const match = /f(\d{4})\.(?:png|jpg|jpeg)$/i.exec(row.storageKey);
  return match ? Number(match[1]) : null;
}

/** Resolve results.frame_track (verbatim engine contract jsonb) + registered
 *  frame_image evidence rows into the modal payload: camelCase stats/window
 *  plus per-frame /api/media image URLs. Frames whose PNG evidence is not
 *  registered ship WITHOUT that field's URL — absence stays absence. A
 *  contract-drifted payload resolves to null (the classifier already rejects
 *  such points; the raw jsonb stays on the row as evidence). */
function frameTrackDetailOf(
  r: Result,
  frameArtifacts: EvidenceRow[],
): FrameTrackDetail | null {
  if (r.frameTrack === null || r.frameTrack === undefined) return null;
  const parsed = parseFrameTrack(r.frameTrack);
  if (!parsed.ok) return null;
  const ft = parsed.value;
  const urlByFieldFrame = new Map<string, string>();
  for (const row of frameArtifacts) {
    const index = frameIndexOf(row);
    const field =
      row.field ??
      ft.fields.find((f) => row.storageKey.includes(`/${f}/`)) ??
      null;
    if (index === null || !field) continue;
    urlByFieldFrame.set(`${field}:${index}`, mediaStore.url(row.storageKey));
  }
  return {
    periodS: ft.period_s,
    periodsRetained: ft.periods_retained,
    stationary: ft.stationary,
    driftFrac: ft.drift_frac,
    window: { tStart: ft.window.t_start, tEnd: ft.window.t_end },
    stats: ft.stats,
    fields: ft.fields,
    frames: ft.frames.map((frame) => ({
      i: frame.i,
      t: frame.t,
      cl: frame.cl,
      cd: frame.cd,
      cm: frame.cm,
      imageUrls: Object.fromEntries(
        ft.fields.flatMap((field) => {
          const url = urlByFieldFrame.get(`${field}:${frame.i}`);
          return url ? [[field, url] as const] : [];
        }),
      ),
    })),
  };
}

/** Strict-parse results.steady_history into the modal's camelCase shape.
 *  A drifted payload resolves to null — the chart never renders invented
 *  samples (the raw jsonb stays on the row as evidence). */
function steadyHistoryDetailOf(r: Result): SteadyHistoryDetail | null {
  if (r.steadyHistory === null || r.steadyHistory === undefined) return null;
  const parsed = parseSteadyHistory(r.steadyHistory);
  if (!parsed.ok) return null;
  const sh = parsed.value;
  return {
    iterations: sh.iterations,
    cl: sh.cl,
    cd: sh.cd,
    cm: sh.cm,
    window: { startIter: sh.window.start_iter, endIter: sh.window.end_iter },
    meanStable: sh.mean_stable,
    note: sh.note,
  };
}

/** Latest verify-queue item covering this point's cell+angle (contract 4) —
 *  the modal header renders "verify pending"/"disagreed" from the REAL queue
 *  row, never inferred from fidelity alone. */
async function uransVerifyDetailOf(
  r: Result,
): Promise<UransVerifyDetail | null> {
  if (!r.simulationPresetRevisionId) return null;
  const [item] = await pointStage("verification", db
    .select({
      state: simUransVerifyQueue.state,
      deltaCl: simUransVerifyQueue.deltaCl,
      deltaCd: simUransVerifyQueue.deltaCd,
      deltaCm: simUransVerifyQueue.deltaCm,
    })
    .from(simUransVerifyQueue)
    .where(
      and(
        eq(simUransVerifyQueue.airfoilId, r.airfoilId),
        eq(simUransVerifyQueue.revisionId, r.simulationPresetRevisionId),
        eq(simUransVerifyQueue.aoaDeg, r.aoaDeg),
      ),
    )
    .orderBy(desc(simUransVerifyQueue.createdAt))
    .limit(1));
  return item ?? null;
}

function hasPeriodLockedFrames(track: FrameTrackDetail | null): boolean {
  if (!track || track.periodS === null || track.periodS <= 0 || track.frames.length < 2) return false;
  const { tStart, tEnd } = track.window;
  // The engine reports fractional periods available, but the statistics window
  // covers their whole-period floor. Frames may cover just the last few periods.
  const cycles = Math.floor(track.periodsRetained + FRAME_TRACK_PERIOD_EPSILON);
  const windowCycles = (tEnd - tStart) / track.periodS;
  if (cycles < 1 || Math.abs(windowCycles - cycles) > FRAME_TRACK_PERIOD_EPSILON * cycles) return false;
  const tolerance = FRAME_TRACK_PERIOD_EPSILON * Math.max(1, Math.abs(tStart), Math.abs(tEnd));
  return track.frames.every((frame, index, frames) => frame.t >= tStart - tolerance && frame.t <= tEnd + tolerance &&
    (index === 0 || (frame.t > frames[index - 1]!.t && frame.i > frames[index - 1]!.i)));
}

function recordedUransFlowOutcome(
  r: SelectedDetailResult, track: FrameTrackDetail | null,
): SimulationDetail["uransFlowOutcome"] {
  if (r.fidelity !== "urans_precalc" && r.fidelity !== "urans_full" &&
      !(r.fidelity === null && r.regime === "urans")) return null;
  const periodic = hasPeriodLockedFrames(track);
  if (r.noSheddingCertificate != null)
    return !periodic && parseNoSheddingCertificate(r.noSheddingCertificate).ok ? "no_shedding" : null;
  return periodic ? "periodic" : null;
}

type StoredMediaRow = typeof resultMedia.$inferSelect;
type StoredFieldMedia = FieldMedia & Pick<StoredMediaRow,
  "id" | "mimeType" | "sha256" | "byteSize" | "renderProfileKey" | "evidenceSha256"
> & {
  resultId: string;
  resultAttemptId: string;
  imageId?: string;
  imageMimeType?: string;
  meanId?: string;
  meanMimeType?: string;
  videoId?: string;
  videoMimeType?: string;
};

/** Each field uses one profile, manifest and scale across all playback roles. */
function storedFieldMediaOf(
  rows: StoredMediaRow[],
  scales: Array<typeof fieldColorScales.$inferSelect>,
  attempt: Pick<DetailAttempt, "id" | "resultId">,
  selected: boolean,
  manifestSha256: string | null,
): Partial<Record<FieldId, StoredFieldMedia>> {
  const media: Partial<Record<FieldId, StoredFieldMedia>> = {};
  const preferred = (row: StoredMediaRow) => selected
    ? row.renderProfileKey === "default:v1:zoom2"
    : row.renderProfileKey.startsWith(`attempt-media:v1:${attempt.id}:`);
  const candidates = rows.filter(row =>
    row.resultId === attempt.resultId && row.resultAttemptId === attempt.id &&
    row.field !== null && Object.hasOwn(ENGINE_TO_FIELD, row.field) &&
    row.mimeType.startsWith(`${row.kind}/`) &&
    (row.evidenceSha256 === null || row.evidenceSha256 === manifestSha256),
  ).sort((left, right) =>
    Number(preferred(right)) - Number(preferred(left)) ||
    right.createdAt.getTime() - left.createdAt.getTime() || left.id.localeCompare(right.id),
  );
  const groups = new Map<string, StoredMediaRow[]>();
  for (const row of candidates) {
    const key = JSON.stringify([row.field, row.renderProfileKey, row.evidenceSha256,
      row.colorScaleId, row.colorScaleVersion, row.scaleVmin, row.scaleVmax, row.scalePolicy]);
    const group = groups.get(key) ?? [];
    group.push(row);
    groups.set(key, group);
  }
  const scaleById = new Map(scales.map(scale => [scale.id, scale]));
  for (const group of groups.values()) {
    const field = ENGINE_TO_FIELD[group[0]!.field!];
    if (media[field]) continue;
    const image = group.find(row => row.kind === "image" && row.role === "instantaneous");
    const video = group.find(row => row.kind === "video" && row.role === "instantaneous");
    const mean = group.find(row => row.kind === "image" && row.role === "mean");
    const primary = video ?? image ?? mean ?? group[0]!;
    const entry: StoredFieldMedia = {
      id: primary.id,
      resultId: primary.resultId,
      resultAttemptId: attempt.id,
      field,
      kind: primary.kind,
      url: resultMediaUrl(primary.id),
      mimeType: primary.mimeType,
      sha256: primary.sha256,
      byteSize: primary.byteSize,
      renderProfileKey: primary.renderProfileKey,
      evidenceSha256: primary.evidenceSha256,
    };
    if (image) {
      entry.imageId = image.id;
      entry.imageUrl = resultMediaUrl(image.id);
      entry.imageMimeType = image.mimeType;
    }
    if (video) {
      entry.videoId = video.id;
      entry.videoUrl = resultMediaUrl(video.id);
      entry.videoMimeType = video.mimeType;
    }
    if (mean) {
      entry.meanId = mean.id;
      entry.meanUrl = resultMediaUrl(mean.id);
      entry.meanMimeType = mean.mimeType;
    }
    const scale = primary.colorScaleId ? scaleById.get(primary.colorScaleId) : null;
    if (scale && scale.field === primary.field && scale.renderProfileKey === primary.renderProfileKey) {
      entry.scale = {
        mode: "track",
        vmin: primary.scaleVmin ?? scale.vmin,
        vmax: primary.scaleVmax ?? scale.vmax,
        policy: primary.scalePolicy ?? scale.scalePolicy,
        version: primary.colorScaleVersion ?? scale.version,
        status: scale.status,
      };
    }
    media[field] = entry;
  }
  return media;
}

async function solvedDetail(
  name: string,
  re: number,
  r: SelectedDetailResult,
  observation?: SimulationDetail["observation"],
): Promise<SimulationDetailWithReview | null> {
  const attempt = r.selectedAttempt;
  if (
    attempt.resultId !== r.id || attempt.airfoilId !== r.airfoilId ||
    attempt.bcId !== r.bcId || attempt.aoaDeg !== r.aoaDeg ||
    attempt.simulationPresetRevisionId !== r.simulationPresetRevisionId ||
    (!observation &&
      (!finiteStored(r.cl) || !finiteStored(r.cd) || r.cd <= 0)) ||
    !finiteStored(re) ||
    re <= 0
  ) {
    return null;
  }
  const cl = r.cl;
  const cd = r.cd;
  const review = await pointStage("review", activeReviewVerdict(db, r.id));
  const mediaCandidates = await pointStage("media", db
    .select({
      media: resultMedia,
      bindingId: resultMediaStorageBindings.resultMediaId,
      uploadState: resultMediaStorageUploads.state,
      uploadError: resultMediaStorageUploads.error,
    })
    .from(resultMedia)
    .leftJoin(
      resultMediaStorageBindings,
      eq(resultMediaStorageBindings.resultMediaId, resultMedia.id),
    )
    .leftJoin(
      resultMediaStorageUploads,
      eq(resultMediaStorageUploads.resultMediaId, resultMedia.id),
    )
    .where(
      and(
        eq(resultMedia.resultId, r.id),
        eq(resultMedia.resultAttemptId, attempt.id),
      ),
    ));
  const rows = mediaCandidates
    .filter(
      (row) =>
        row.bindingId ||
        !(
          row.uploadState === "retry_wait" &&
          row.uploadError?.startsWith(
            RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER,
          )
        ),
    )
    .map((row) => row.media);
  const scaleIds = Array.from(
    new Set(
      rows
        .map((row) => row.colorScaleId)
        .filter((id): id is string => Boolean(id)),
    ),
  );
  const scales = scaleIds.length
    ? await pointStage("scales", db
        .select()
        .from(fieldColorScales)
        .where(inArray(fieldColorScales.id, scaleIds)))
    : [];
  // The modal needs the immutable archive and a concise scientific evidence
  // index, not thousands of individual tar members. A legacy result can own
  // 2,000+ time-directory rows; serializing those made the browser spend tens
  // of seconds parsing/rendering a multi-megabyte payload before media controls
  // appeared. The aggregate engine/openfoam bundle remains a lossless download
  // of every omitted mesh, dictionary, and time-directory member.
  const [frameArtifacts, evidenceRows] = await pointStage("artifacts", Promise.all([
    db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, r.id),
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            attempt.id,
          ),
          eq(solverEvidenceArtifacts.kind, FRAME_IMAGE_ARTIFACT_KIND),
        ),
      )
      .orderBy(desc(solverEvidenceArtifacts.createdAt)),
    db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, r.id),
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            attempt.id,
          ),
          inArray(solverEvidenceArtifacts.kind, [
            "manifest",
            "engine_bundle",
            "openfoam_bundle",
            "vtk_window",
            "log",
            "force_coefficients",
            "field_data",
          ]),
        ),
      )
      .orderBy(desc(solverEvidenceArtifacts.createdAt)),
  ]));
  const [storedHist] = await pointStage("forceRow", db
    .select()
    .from(forceHistory)
    .where(
      and(
        eq(forceHistory.resultId, r.id),
        eq(forceHistory.resultAttemptId, attempt.id),
      ),
    )
    .limit(1));
  const hist = storedHist ? await pointStage("forceHistory", readStoredForceHistory(db, storedHist)) : undefined;
  const [revision] = r.simulationPresetRevisionId
    ? await pointStage("setup", db
        .select()
        .from(simulationPresetRevisions)
        .where(eq(simulationPresetRevisions.id, r.simulationPresetRevisionId))
        .limit(1))
    : [];
  const snapshot = revision?.snapshot as unknown as
    | SimulationSetupSnapshot
    | undefined;
  const [legacyCondition] = snapshot
    ? []
    : await pointStage("setup", db
        .select({ bc: boundaryConditions, mediumName: mediums.name })
        .from(boundaryConditions)
        .innerJoin(mediums, eq(boundaryConditions.mediumId, mediums.id))
        .where(eq(boundaryConditions.id, r.bcId))
        .limit(1));
  const setup = snapshotParts(snapshot);
  const mach = r.mach ?? revision?.mach ?? setup?.mach;
  if (!finiteStored(mach) || mach < 0) return null;
  const snapshotMesh =
    setup?.mesh &&
    typeof setup.mesh.mesher === "string" &&
    setup.mesh.mesher.trim() &&
    finiteStored(setup.mesh.farfieldRadiusChords) &&
    finiteStored(setup.mesh.wakeLengthChords) &&
    finiteStored(setup.mesh.nSurface) &&
    finiteStored(setup.mesh.nRadial) &&
    finiteStored(setup.mesh.nWake) &&
    finiteStored(setup.mesh.targetYPlus) &&
    finiteStored(setup.mesh.spanChords)
      ? {
          mesher: setup.mesh.mesher,
          farfieldRadiusChords: setup.mesh.farfieldRadiusChords,
          wakeLengthChords: setup.mesh.wakeLengthChords,
          nSurface: setup.mesh.nSurface,
          nRadial: setup.mesh.nRadial,
          nWake: setup.mesh.nWake,
          targetYPlus: setup.mesh.targetYPlus,
          spanChords: setup.mesh.spanChords,
          nCells: r.nCells,
          yPlusAvg: r.yPlusAvg,
          yPlusMax: r.yPlusMax,
          iterations: r.iterations,
          finalResidual: r.finalResidual,
        }
      : null;
  const snapshotCondition =
    snapshot &&
    setup &&
    typeof setup.mediumName === "string" &&
    setup.mediumName.trim() &&
    finiteStored(setup.speedMps) &&
    setup.speedMps >= 0 &&
    finiteStored(setup.referenceChordM) &&
    setup.referenceChordM > 0 &&
    finiteStored(setup.temperatureK) &&
    setup.temperatureK > 0 &&
    finiteStored(setup.pressurePa) &&
    setup.pressurePa > 0
      ? {
          boundaryConditionName: snapshot.preset.name,
          mediumName: setup.mediumName,
          speedMps: setup.speedMps,
          referenceChordM: setup.referenceChordM,
          temperatureK: setup.temperatureK,
          pressurePa: setup.pressurePa,
          density: setup.density,
          dynamicViscosity: setup.dynamicViscosity,
          kinematicViscosity: setup.kinematicViscosity,
          turbulenceModel: snapshot.solver.turbulenceModel,
          turbulenceIntensity: snapshot.boundary.turbulenceIntensity,
          viscosityRatio: snapshot.boundary.viscosityRatio,
          mesh: snapshotMesh,
        }
      : null;
  const frameTrack = frameTrackDetailOf(r, frameArtifacts);
  const storedManifest = exactAttemptManifest(r, attempt, evidenceRows);
  const media = storedFieldMediaOf(rows, scales, attempt,
    r.currentResultAttemptId === attempt.id, storedManifest?.sha256 ?? null);
  const manifest = currentRenderManifest(r, attempt, evidenceRows);
  let renderTarget: SimulationDetail["renderTarget"] = null;
  if (manifest && rows.some(row => row.field && Object.hasOwn(ENGINE_TO_FIELD, row.field) &&
    (!row.evidenceSha256 || row.evidenceSha256 === manifest.sha256))) {
    const delegated = !attempt.engineJobId || !attempt.engineCaseSlug || attempt.engineJobId.startsWith("sync:");
    const available = delegated
      ? (await remoteRenderAuthorities({ resultId: r.id, resultAttemptId: attempt.id, evidenceSha256: manifest.sha256 })).length === 1
      : typeof manifest.metadata?.evidenceBase === "string" && !!manifest.metadata.evidenceBase.trim() &&
        finiteStored(r.chord) && r.chord > 0 && finiteStored(r.speed) && r.speed > 0;
    if (available) renderTarget = { resultAttemptId: attempt.id, manifestSha256: manifest.sha256 };
  }
  return {
    renderTarget,
    resultId: r.id,
    resultAttemptId: attempt.id,
    numericalConvergence: r.converged ?? null,
    uransFlowOutcome: recordedUransFlowOutcome(r, frameTrack),
    status: observation ? "evidence" : "solved",
    ...(observation ? { observation } : {}),
    regime: r.unsteady ? "stalled" : "attached",
    airfoilName: name,
    alpha: r.aoaDeg,
    re,
    mach,
    cl,
    cd,
    cm: r.cm,
    ld: r.clCd ?? (cl !== null && cd !== null && cd > 0 ? cl / cd : null),
    clStd: r.clStd,
    cdStd: r.cdStd,
    strouhal: r.strouhal,
    media: Object.keys(media).length ? media : null,
    availableFields: Object.keys(media) as FieldId[],
    evidenceArtifacts: evidenceRows.map((row) => ({
      id: row.id,
      kind: row.kind,
      field: row.field,
      role: row.role,
      url: mediaStore.url(row.storageKey),
      downloadUrl: mediaStore.url(row.storageKey),
      mimeType: row.mimeType,
      sha256: row.sha256,
      byteSize: row.byteSize,
      metadata: row.metadata ?? {},
    })),
    history: hist ? { t: hist.t, cl: hist.cl, cd: hist.cd } : null,
    frameTrack,
    fidelity: parsePointFidelity(r.fidelity),
    steadyHistory: steadyHistoryDetailOf(r),
    uransVerify: await uransVerifyDetailOf(r),
    review: review
      ? {
          verdict: review.verdict,
          note: review.note,
          reviewer: review.reviewer,
          at: review.createdAt.toISOString(),
        }
      : undefined,
    condition: snapshotCondition
      ? snapshotCondition
      : legacyCondition
        ? {
            boundaryConditionName: legacyCondition.bc.name,
            mediumName: legacyCondition.mediumName,
            speedMps: legacyCondition.bc.speedMps,
            referenceChordM: legacyCondition.bc.referenceChordM,
            temperatureK: legacyCondition.bc.temperatureK,
            pressurePa: legacyCondition.bc.pressurePa,
            density: legacyCondition.bc.density,
            dynamicViscosity: legacyCondition.bc.dynamicViscosity,
            kinematicViscosity: legacyCondition.bc.kinematicViscosity,
            turbulenceModel: legacyCondition.bc.turbulenceModel,
            turbulenceIntensity: legacyCondition.bc.turbulenceIntensity,
            viscosityRatio: legacyCondition.bc.viscosityRatio,
            mesh: {
              mesher: legacyCondition.bc.mesher,
              farfieldRadiusChords: legacyCondition.bc.farfieldRadiusChords,
              wakeLengthChords: legacyCondition.bc.wakeLengthChords,
              nSurface: legacyCondition.bc.nSurface,
              nRadial: legacyCondition.bc.nRadial,
              nWake: legacyCondition.bc.nWake,
              targetYPlus: legacyCondition.bc.targetYPlus,
              spanChords: legacyCondition.bc.spanChords,
              nCells: r.nCells,
              yPlusAvg: r.yPlusAvg,
              yPlusMax: r.yPlusMax,
              iterations: r.iterations,
              finalResidual: r.finalResidual,
            },
          }
        : null,
  };
}

export async function assembleSim(
  slug: string,
  re?: number,
  aoa?: number,
  resultId?: string,
  resultAttemptId?: string,
): Promise<SimulationDetail | null> {
  const [a] = await pointStage("airfoil", db
    .select()
    .from(airfoils)
    .where(
      and(
        eq(airfoils.slug, slug),
        isNull(airfoils.archivedAt),
        isNull(airfoils.deletedAt),
      ),
    )
    .limit(1));
  if (!a) return null;

  if (resultId && resultAttemptId) {
    const [selected] = await pointStage("selection", db
      .select({
        ...selectedDetailColumns,
        // Keep the exact diagnostic accessible, with its effective negative verdict.
        classification: sql<typeof resultClassifications.$inferSelect.state | null>`CASE
          WHEN ${crossedWallSql(resultAttempts.id)} THEN 'rejected' ELSE ${resultClassifications.state} END`,
        reynolds: simulationPresetRevisions.reynolds,
      })
      .from(results)
      .innerJoin(
        resultAttempts,
        and(
          eq(resultAttempts.resultId, results.id),
          eq(resultAttempts.id, resultAttemptId),
          eq(resultAttempts.airfoilId, a.id),
          eq(
            resultAttempts.simulationPresetRevisionId,
            results.simulationPresetRevisionId,
          ),
        ),
      )
      .innerJoin(
        simulationPresetRevisions,
        eq(
          simulationPresetRevisions.id,
          resultAttempts.simulationPresetRevisionId,
        ),
      )
      .leftJoin(
        resultClassifications,
        and(
          eq(resultClassifications.resultAttemptId, resultAttempts.id),
          sql`(${resultClassifications.state} NOT IN ('accepted','needs_urans')
            OR ${requestedOrderEligibleSql(resultAttempts.id)})`,
        ),
      )
      .where(
        and(
          eq(results.id, resultId),
          eq(results.airfoilId, a.id),
          publicSimAttemptVisibleSql(resultId, resultAttemptId),
        ),
      )
      .limit(1));
    if (!selected) return null;
    return solvedDetail(
      a.name,
      selected.reynolds,
      await selectedResultProjection(selected.result, selected.attempt),
      {
        method: selected.attempt.regime === "urans" ? "URANS" : "RANS",
        classification: selected.classification,
        converged: selected.attempt.converged === true,
        error: selected.attempt.error?.slice(0, 600) ?? null,
      },
    );
  }

  if (resultId) {
    const [selected] = await pointStage("selection", db
      .select({
        ...selectedDetailColumns,
        revisionReynolds: simulationPresetRevisions.reynolds,
      })
      .from(results)
      .innerJoin(
        resultAttempts,
        and(
          eq(resultAttempts.id, results.currentResultAttemptId),
          eq(resultAttempts.resultId, results.id),
        ),
      )
      .innerJoin(
        resultClassifications,
        eq(resultClassifications.resultAttemptId, resultAttempts.id),
      )
      .leftJoin(
        simulationPresetRevisions,
        eq(simulationPresetRevisions.id, resultAttempts.simulationPresetRevisionId),
      )
      .where(
        and(
          eq(results.id, resultId),
          eq(results.airfoilId, a.id),
          eq(resultAttempts.source, "solved"),
          eq(resultAttempts.status, "done"),
          requestedOrderEligibleSql(resultAttempts.id),
          inArray(resultClassifications.state, ["accepted", "needs_urans"]),
        ),
      )
      .limit(1));
    if (!selected) return null;
    const r = await selectedResultProjection(selected.result, selected.attempt);
    const effectiveRe = r.reynolds ?? selected.revisionReynolds ?? re;
    if (!finiteStored(effectiveRe) || effectiveRe <= 0) return null;
    return solvedDetail(a.name, effectiveRe, r);
  }

  if (re === undefined || aoa === undefined) return null;

  const [air] = await pointStage("selection", db
    .select({ id: mediums.id })
    .from(mediums)
    .where(eq(mediums.slug, "air"))
    .limit(1));
  if (air) {
    const presets = await pointStage("selection", db
      .select({
        revisionId: simulationPresetRevisions.id,
        reynolds: simulationPresetRevisions.reynolds,
      })
      .from(simulationPresets)
      .innerJoin(
        flowConditions,
        eq(flowConditions.id, simulationPresets.flowConditionId),
      )
      .innerJoin(
        simulationPresetRevisions,
        eq(simulationPresetRevisions.presetId, simulationPresets.id),
      )
      .where(
        and(
          eq(flowConditions.mediumId, air.id),
          eq(simulationPresets.enabled, true),
        ),
      )
      .orderBy(
        desc(simulationPresetRevisions.createdAt),
        desc(simulationPresetRevisions.revisionNumber),
      ));
    const revisionIds = presets.map((preset) => preset.revisionId);
    const reByRevision = new Map(
      presets.map((preset) => [preset.revisionId, preset.reynolds]),
    );
    if (revisionIds.length) {
      const selectedRows = await pointStage("selection", db
        .select(selectedDetailColumns)
        .from(results)
        .innerJoin(
          resultAttempts,
          and(
            eq(resultAttempts.id, results.currentResultAttemptId),
            eq(resultAttempts.resultId, results.id),
          ),
        )
        .innerJoin(
          resultClassifications,
          eq(resultClassifications.resultAttemptId, resultAttempts.id),
        )
        .where(
          and(
            eq(results.airfoilId, a.id),
            inArray(results.simulationPresetRevisionId, revisionIds),
            // Exact-float AoA match (spec §10): results.aoaDeg is written at
            // canonical 1e-4° precision, so canonicalizing the query param
            // makes fractional campaign/refinement angles addressable instead
            // of being rounded to the nearest integer. Fractional evidence can
            // also always be opened by resultId.
            eq(results.aoaDeg, canonicalAoa(aoa)),
            eq(resultAttempts.source, "solved"),
            eq(resultAttempts.status, "done"),
            requestedOrderEligibleSql(resultAttempts.id),
            inArray(resultClassifications.state, ["accepted", "needs_urans"]),
          ),
        ));
      const candidates = selectedRows
        .map(({ result, attempt }) => {
          const effectiveRe =
            result.reynolds ??
            (result.simulationPresetRevisionId
              ? reByRevision.get(result.simulationPresetRevisionId)
              : null);
          return effectiveRe ? { result, attempt, effectiveRe } : null;
        })
        .filter((candidate) => candidate !== null)
        .sort(
          (left, right) =>
            Math.abs(left.effectiveRe - re) - Math.abs(right.effectiveRe - re),
        );
      const match = candidates[0];
      if (
        match &&
        Math.abs(match.effectiveRe - re) <= Math.max(1000, Math.abs(re) * 0.02)
      ) {
        return solvedDetail(a.name, match.effectiveRe, await selectedResultProjection(match.result, match.attempt));
      }
    }
  }
  return null;
}

/**
 * Admin evidence viewer for one explicitly named immutable attempt. Unlike the
 * public detail route, this may expose retained unpublished evidence, but it
 * never guesses a generation and remains admin-gated at the route boundary.
 */
export async function assembleAdminSim(
  resultId: string,
  resultAttemptId: string,
): Promise<SimulationDetail | null> {
  const [selected] = await db
    .select({
      ...selectedDetailColumns,
      airfoilName: airfoils.name,
      revisionReynolds: simulationPresetRevisions.reynolds,
    })
    .from(results)
    .innerJoin(
      resultAttempts,
      and(
        eq(resultAttempts.id, resultAttemptId),
        eq(resultAttempts.resultId, results.id),
        eq(resultAttempts.airfoilId, results.airfoilId),
        eq(resultAttempts.bcId, results.bcId),
        eq(
          resultAttempts.simulationPresetRevisionId,
          results.simulationPresetRevisionId,
        ),
        eq(resultAttempts.aoaDeg, results.aoaDeg),
        eq(resultAttempts.source, "solved"),
      ),
    )
    .innerJoin(
      simulationPresetRevisions,
      eq(
        simulationPresetRevisions.id,
        results.simulationPresetRevisionId,
      ),
    )
    .innerJoin(airfoils, eq(airfoils.id, results.airfoilId))
    .where(eq(results.id, resultId))
    .limit(1);
  if (!selected) return null;
  const projected = await selectedResultProjection(selected.result, selected.attempt);
  const effectiveRe = projected.reynolds ?? selected.revisionReynolds;
  if (!finiteStored(effectiveRe) || effectiveRe <= 0) return null;
  const detail = await solvedDetail(selected.airfoilName, effectiveRe, projected);
  if (!detail) return null;
  // Keep the private registry out of solvedDetail: that assembly is also used
  // by public routes. Only this exact-attempt admin path may link its images.
  const retainedMedia = await retainedAttemptContourMedia(db, { resultId, resultAttemptId });
  if (!retainedMedia) return { ...detail, resultAttemptId: selected.attempt.id };
  const media = { ...detail.media, ...retainedMedia };
  return {
    ...detail,
    resultAttemptId: selected.attempt.id,
    status: "evidence",
    observation: {
      method: selected.attempt.regime === "urans" ? "URANS" : "RANS",
      classification: null,
      converged: selected.attempt.converged === true,
      error: selected.attempt.error?.slice(0, 600) ?? null,
    },
    renderTarget: null,
    evidenceArtifacts: detail.evidenceArtifacts?.map((artifact) => ({
      ...artifact,
      url: retainedAttemptArtifactUrl(resultId, artifact.id),
      downloadUrl: retainedAttemptArtifactUrl(resultId, artifact.id),
      // Storage/provenance metadata stays in the immutable server-side rows.
      // The exact artifact id, MIME type, size and digest remain available.
      metadata: {},
    })),
    media,
    availableFields: Object.keys(media) as FieldId[],
  };
}
