import { DEFAULT_TRANSIENT_MAX_COURANT, type GasThermodynamicModel, type Point } from "@aerodb/core";
import { sql } from "drizzle-orm";
import {
  type AnyPgColumn,
  bigint,
  boolean,
  check,
  doublePrecision,
  foreignKey,
  index,
  integer,
  jsonb,
  pgEnum,
  primaryKey,
  pgTable,
  smallint,
  text,
  timestamp,
  unique,
  uniqueIndex,
  uuid,
} from "drizzle-orm/pg-core";

import {
  DEFAULT_SOLVER_IMPLEMENTATION_ID,
  LEGACY_UNKNOWN_SOLVER_IMPLEMENTATION_ID,
} from "./solver-implementations";

// ---------------------------------------------------------------------------
// Enums — pgEnum for stable closed domains. Python-mirroring domains that may
// grow (turbulence_model, viscosity_model, point_format, airfoil source) are
// plain text to avoid migration churn.
// ---------------------------------------------------------------------------
export const phaseEnum = pgEnum("phase", ["gas", "liquid"]);
export const dataSourceEnum = pgEnum("data_source", ["queued", "solved"]);
export const resultStatusEnum = pgEnum("result_status", [
  "pending",
  "queued",
  "running",
  "done",
  "failed",
  "stale",
]);
export const regimeEnum = pgEnum("regime", ["rans", "urans"]);
export const mediaKindEnum = pgEnum("media_kind", ["image", "video"]);
export const mediaRoleEnum = pgEnum("media_role", [
  "instantaneous",
  "mean",
  "history",
]);
export const evidenceArtifactKindEnum = pgEnum("evidence_artifact_kind", [
  "manifest",
  "engine_bundle",
  "openfoam_bundle",
  "vtk_window",
  "time_directory",
  "log",
  "force_coefficients",
  "mesh",
  "dictionary",
  "field_data",
  // Per-frame URANS PNGs from the frame-track contract (migration 0032) —
  // pinned cross-runtime as FRAME_IMAGE_ARTIFACT_KIND in @aerodb/engine-client.
  "frame_image",
]);
export const presetTargetScopeEnum = pgEnum("preset_target_scope", [
  "all",
  "airfoils",
]);
export const simJobStatusEnum = pgEnum("sim_job_status", [
  "pending",
  "submitted",
  "running",
  "ingesting",
  "done",
  "failed",
  "cancelled",
]);
export const resultClassificationStateEnum = pgEnum(
  "result_classification_state",
  ["accepted", "needs_urans", "superseded_by_urans", "rejected"],
);
export const resultClassificationRegionEnum = pgEnum(
  "result_classification_region",
  ["attached", "near_stall", "post_stall", "unknown"],
);
export const polarFitStatusEnum = pgEnum("polar_fit_status", [
  "final",
  "provisional",
  "insufficient",
]);
export const colorScaleStatusEnum = pgEnum("color_scale_status", [
  "active",
  "rebalancing",
  "failed",
]);
export const syncDataTypeEnum = pgEnum("sync_data_type", [
  "sweeps",
  "airfoils",
  "catalog_metadata",
  "mediums",
  "simulation_setup",
  "polars",
  "evidence_artifacts",
  "result_media",
]);
export const syncPromiseStatusEnum = pgEnum("sync_promise_status", [
  "active",
  "fulfilled",
  "expired",
  "cancelled",
]);
export const syncImportConflictStatusEnum = pgEnum(
  "sync_import_conflict_status",
  ["pending", "promoted", "archived"],
);
export const syncModeEnum = pgEnum("sync_mode", [
  "full",
  "db_only_remote_assets",
]);
export const remoteSolverStatusEnum = pgEnum("remote_solver_status", [
  "disabled",
  "idle",
  "syncing",
  "claiming",
  "solving",
  "pushing",
  "error",
  "offline",
]);
export const remoteAssetAvailabilityEnum = pgEnum("remote_asset_availability", [
  "remote_only",
  "cached",
  "missing",
  "failed",
]);
export const solverEvidenceBlobBackendEnum = pgEnum(
  "solver_evidence_blob_backend",
  ["volume", "gcs"],
);
export const solverEvidenceBlobCompressionEnum = pgEnum(
  "solver_evidence_blob_compression",
  ["gzip", "zstd"],
);
export const solverEvidenceArchiveStateEnum = pgEnum(
  "solver_evidence_archive_state",
  ["current", "superseded"],
);
export const resultMediaLocalReclaimStateEnum = pgEnum(
  "result_media_local_reclaim_state",
  ["pending", "running", "retry_wait", "reclaimed"],
);
export const resultMediaStorageUploadStateEnum = pgEnum(
  "result_media_storage_upload_state",
  ["pending", "running", "retry_wait", "bound"],
);
/**
 * The interpretation is the versioned scientific reduction of immutable raw
 * solver evidence.  It deliberately has a different lifecycle from the
 * producing result attempt: an attempt can be reinterpreted as the reducer
 * improves without ever rewriting the attempt or its archive.
 */
export const resultInterpretationStateEnum = pgEnum(
  "result_interpretation_state",
  [
    "accepted",
    "continuation_required",
    "terminal_failure",
    "legacy_uncertified",
  ],
);
export const resultInterpretationRegimeEnum = pgEnum(
  "result_interpretation_regime",
  [
    "legacy_engine_reported",
    "rans_hold",
    "steady_equivalent",
    "periodic",
    "broadband_stationary",
    "trending_unresolved",
  ],
);
export const resultInterpretationCycleDispositionEnum = pgEnum(
  "result_interpretation_cycle_disposition",
  [
    "selected",
    "startup",
    "hard_corrupt",
    "settling_outlier",
    "cadence_unresolved",
    "numerically_noisy",
    "insufficient_frames",
  ],
);

const ts = () => timestamp({ withTimezone: true });
export const ALL_IMAGE_FIELDS = [
  "velocity_magnitude",
  "velocity_x",
  "velocity_y",
  "pressure",
  "pressure_coefficient",
  "vorticity",
  "turbulent_kinetic_energy",
  "turbulent_viscosity",
] as const;

// ---------------------------------------------------------------------------
// 1. Categories — tree via parent_id, with a denormalized materialized `path`
//    (slugs joined by '/') for O(1) breadcrumbs and subtree queries.
// ---------------------------------------------------------------------------
export const categories = pgTable(
  "categories",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull(),
    name: text("name").notNull(),
    parentId: uuid("parent_id").references((): AnyPgColumn => categories.id),
    path: text("path").notNull(),
    depth: integer("depth").notNull().default(0),
    sortOrder: integer("sort_order").notNull().default(0),
    description: text("description"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    slugUq: uniqueIndex("categories_slug_uq").on(t.slug),
    pathIdx: index("categories_path_idx").on(t.path),
    parentIdx: index("categories_parent_idx").on(t.parentId),
  }),
);

// ---------------------------------------------------------------------------
// 2. Airfoils — point data (jsonb) + promoted derived-geometry scalars.
// ---------------------------------------------------------------------------
export const airfoils = pgTable(
  "airfoils",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    categoryId: uuid("category_id")
      .notNull()
      .references(() => categories.id),
    source: text("source").notNull().default("naca-analytic"),
    points: jsonb("points").$type<Point[]>().notNull(),
    pointFormat: text("point_format").notNull().default("selig"),
    nacaT: doublePrecision("naca_t"),
    nacaM: doublePrecision("naca_m"),
    nacaP: doublePrecision("naca_p"),
    thicknessPct: doublePrecision("thickness_pct"),
    thicknessXPct: doublePrecision("thickness_x_pct"),
    camberPct: doublePrecision("camber_pct"),
    camberXPct: doublePrecision("camber_x_pct"),
    leRadiusPct: doublePrecision("le_radius_pct"),
    teThicknessPct: doublePrecision("te_thickness_pct"),
    areaProfile: doublePrecision("area_profile"),
    areaUpper: doublePrecision("area_upper"),
    areaLower: doublePrecision("area_lower"),
    areaCamber: doublePrecision("area_camber"),
    areaUpperPositive: doublePrecision("area_upper_positive"),
    areaUpperNegative: doublePrecision("area_upper_negative"),
    areaLowerPositive: doublePrecision("area_lower_positive"),
    areaLowerNegative: doublePrecision("area_lower_negative"),
    areaCamberPositive: doublePrecision("area_camber_positive"),
    areaCamberNegative: doublePrecision("area_camber_negative"),
    refRe: bigint("ref_re", { mode: "number" }).default(300000),
    refLdmax: doublePrecision("ref_ldmax"),
    refClmax: doublePrecision("ref_clmax"),
    refCdmin: doublePrecision("ref_cdmin"),
    refMetricsSource: dataSourceEnum("ref_metrics_source")
      .notNull()
      .default("queued"),
    // Computed geometric property (see @aerodb/core isAirfoilSymmetric); campaigns
    // solve only α ≥ 0 for symmetric airfoils and derive the negative side.
    isSymmetric: boolean("is_symmetric").notNull().default(false),
    symmetryCheckedAt: ts(),
    tags: text("tags")
      .array()
      .notNull()
      .default(sql`'{}'::text[]`),
    archivedAt: ts(),
    deletedAt: ts(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    categoryIdx: index("airfoils_category_idx").on(t.categoryId),
    thicknessIdx: index("airfoils_thickness_idx").on(t.thicknessPct),
    ldmaxIdx: index("airfoils_ldmax_idx").on(t.refLdmax),
    archivedIdx: index("airfoils_archived_idx").on(t.archivedAt),
    deletedIdx: index("airfoils_deleted_idx").on(t.deletedAt),
  }),
);

export const hashtags = pgTable(
  "hashtags",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull(),
    name: text("name").notNull(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    slugUq: uniqueIndex("hashtags_slug_uq").on(t.slug),
    nameIdx: index("hashtags_name_idx").on(t.name),
  }),
);

export const airfoilHashtags = pgTable(
  "airfoil_hashtags",
  {
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    hashtagId: uuid("hashtag_id")
      .notNull()
      .references(() => hashtags.id, { onDelete: "cascade" }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.airfoilId, t.hashtagId] }),
    hashtagIdx: index("airfoil_hashtags_hashtag_idx").on(t.hashtagId),
  }),
);

// ---------------------------------------------------------------------------
// 3. Mediums — density + a discriminated viscosity model. The resolved
//    dynamic/kinematic viscosity scalars are what feed Reynolds and the solver.
// ---------------------------------------------------------------------------
export const mediums = pgTable("mediums", {
  id: uuid("id").primaryKey().defaultRandom(),
  slug: text("slug").notNull().unique(),
  name: text("name").notNull(),
  phase: phaseEnum("phase").notNull(),
  density: doublePrecision("density").notNull(),
  refTemperatureK: doublePrecision("ref_temperature_k")
    .notNull()
    .default(288.15),
  refPressurePa: doublePrecision("ref_pressure_pa").notNull().default(101325),
  viscosityModel: text("viscosity_model").notNull(), // constant | sutherland | table
  constantDynamicViscosity: doublePrecision("constant_dynamic_viscosity"),
  sutherlandMuRef: doublePrecision("sutherland_mu_ref"),
  sutherlandTRef: doublePrecision("sutherland_t_ref"),
  sutherlandS: doublePrecision("sutherland_s"),
  dynamicViscosity: doublePrecision("dynamic_viscosity").notNull(),
  kinematicViscosity: doublePrecision("kinematic_viscosity").notNull(),
  speedOfSound: doublePrecision("speed_of_sound"),
  gasThermodynamics: jsonb("gas_thermodynamics").$type<GasThermodynamicModel>(),
  notes: text("notes"),
  isSeeded: boolean("is_seeded").notNull().default(false),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
}, (table) => ({
  gasThermodynamicsPhase: check(
    "mediums_gas_thermodynamics_phase_check",
    sql`${table.gasThermodynamics} IS NULL OR (${table.phase} = 'gas' AND jsonb_typeof(${table.gasThermodynamics}) = 'object')`,
  ),
}));

export const mediumViscosityTablePoints = pgTable(
  "medium_viscosity_table_points",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    mediumId: uuid("medium_id")
      .notNull()
      .references(() => mediums.id, { onDelete: "cascade" }),
    temperatureK: doublePrecision("temperature_k").notNull(),
    dynamicViscosity: doublePrecision("dynamic_viscosity").notNull(),
    sortOrder: integer("sort_order").notNull().default(0),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    mediumIdx: index("medium_viscosity_points_medium_idx").on(t.mediumId),
    orderUq: uniqueIndex("medium_viscosity_points_order_uq").on(
      t.mediumId,
      t.sortOrder,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 4. CFD setup registries — separate physical, reference-geometry, numerical, execution, output,
//    and sweep records. Simulation preset revisions are immutable job/result
//    snapshots assembled from the reusable records.
// ---------------------------------------------------------------------------
export const flowConditions = pgTable(
  "flow_conditions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    mediumId: uuid("medium_id")
      .notNull()
      .references(() => mediums.id),
    temperatureK: doublePrecision("temperature_k").notNull().default(288.15),
    pressurePa: doublePrecision("pressure_pa").notNull().default(101325),
    speedMps: doublePrecision("speed_mps").notNull().default(50),
    density: doublePrecision("density").notNull().default(1.225),
    dynamicViscosity: doublePrecision("dynamic_viscosity")
      .notNull()
      .default(1.789e-5),
    kinematicViscosity: doublePrecision("kinematic_viscosity")
      .notNull()
      .default(1.46e-5),
    mach: doublePrecision("mach"),
    isSeeded: boolean("is_seeded").notNull().default(false),
    origin: text("origin").notNull().default("user"), // seeded | user | campaign — set once at INSERT
    createdByCampaignId: uuid("created_by_campaign_id").references(
      (): AnyPgColumn => simCampaigns.id,
      {
        onDelete: "set null",
      },
    ),
    // mediumId|T|P|speed at canonical SI precision, INPUT values only (see
    // flowConditionCanonicalKey in simulation-setup.ts). Nullable until backfilled.
    canonicalKey: text("canonical_key"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    mediumIdx: index("flow_conditions_medium_idx").on(t.mediumId),
    canonicalKeyUq: uniqueIndex("flow_conditions_canonical_key_uq").on(
      t.canonicalKey,
    ),
  }),
);

export const referenceGeometryProfiles = pgTable(
  "reference_geometry_profiles",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    geometryType: text("geometry_type").notNull().default("airfoil_2d"),
    referenceLengthKind: text("reference_length_kind")
      .notNull()
      .default("chord"),
    referenceLengthM: doublePrecision("reference_length_m")
      .notNull()
      .default(1.0),
    spanM: doublePrecision("span_m"),
    referenceAreaM2: doublePrecision("reference_area_m2"),
    isSeeded: boolean("is_seeded").notNull().default(false),
    origin: text("origin").notNull().default("user"), // seeded | user | campaign — set once at INSERT
    createdByCampaignId: uuid("created_by_campaign_id").references(
      (): AnyPgColumn => simCampaigns.id,
      {
        onDelete: "set null",
      },
    ),
    // type|kind|chord|span|area at canonical SI precision, INPUT values only (see
    // referenceGeometryCanonicalKey in simulation-setup.ts). Nullable until backfilled.
    canonicalKey: text("canonical_key"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    geometryTypeIdx: index("reference_geometry_profiles_type_idx").on(
      t.geometryType,
    ),
    canonicalKeyUq: uniqueIndex(
      "reference_geometry_profiles_canonical_key_uq",
    ).on(t.canonicalKey),
  }),
);

// Deprecated compatibility bridge. Do not use this table for new setup logic:
// flow_conditions owns medium/T/P/speed, reference_geometry_profiles owns
// chord/reference scale, and simulation_preset_revisions cache Reynolds.
export const operatingConditions = pgTable(
  "operating_conditions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    mediumId: uuid("medium_id")
      .notNull()
      .references(() => mediums.id),
    referenceChordM: doublePrecision("reference_chord_m")
      .notNull()
      .default(1.0),
    temperatureK: doublePrecision("temperature_k").notNull().default(288.15),
    pressurePa: doublePrecision("pressure_pa").notNull().default(101325),
    speedMps: doublePrecision("speed_mps").notNull().default(50),
    density: doublePrecision("density").notNull().default(1.225),
    dynamicViscosity: doublePrecision("dynamic_viscosity")
      .notNull()
      .default(1.789e-5),
    kinematicViscosity: doublePrecision("kinematic_viscosity")
      .notNull()
      .default(1.46e-5),
    reynolds: bigint("reynolds", { mode: "number" }).notNull(),
    mach: doublePrecision("mach"),
    isSeeded: boolean("is_seeded").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    mediumIdx: index("operating_conditions_medium_idx").on(t.mediumId),
    reIdx: index("operating_conditions_reynolds_idx").on(t.reynolds),
  }),
);

export const boundaryProfiles = pgTable("boundary_profiles", {
  id: uuid("id").primaryKey().defaultRandom(),
  slug: text("slug").notNull().unique(),
  name: text("name").notNull(),
  turbulenceIntensity: doublePrecision("turbulence_intensity")
    .notNull()
    .default(0.001),
  viscosityRatio: doublePrecision("viscosity_ratio").notNull().default(10),
  sandGrainHeight: doublePrecision("sand_grain_height").notNull().default(0),
  roughnessConstant: doublePrecision("roughness_constant")
    .notNull()
    .default(0.5),
  isSeeded: boolean("is_seeded").notNull().default(false),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

// ---------------------------------------------------------------------------
// Solver identity and runtime topology. A solver implementation is the
// immutable logical/numerical identity used for compatibility. Runtime builds
// are exact executable provenance. Execution pools are mutable operational
// routing/capacity and deliberately do not participate in numerical identity.
// ---------------------------------------------------------------------------
export const solverImplementations = pgTable(
  "solver_implementations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    key: text("key").notNull().unique(),
    family: text("family").notNull(),
    distribution: text("distribution").notNull(),
    releaseVersion: text("release_version").notNull(),
    methodFamily: text("method_family").notNull(),
    adapterContractVersion: integer("adapter_contract_version").notNull(),
    numericsRevision: text("numerics_revision").notNull(),
    capabilities: jsonb("capabilities")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    upstreamUrl: text("upstream_url"),
    licenseSpdx: text("license_spdx"),
    retiredAt: timestamp("retired_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    logicalIdentityUq: uniqueIndex(
      "solver_implementations_logical_identity_uq",
    ).on(
      t.family,
      t.distribution,
      t.releaseVersion,
      t.adapterContractVersion,
      t.numericsRevision,
    ),
    activeIdx: index("solver_implementations_active_idx")
      .on(t.family, t.distribution, t.releaseVersion)
      .where(sql`${t.retiredAt} IS NULL`),
    adapterVersionCheck: check(
      "solver_implementations_adapter_version_check",
      sql`${t.adapterContractVersion} >= 0`,
    ),
  }),
);

export const solverRuntimeBuilds = pgTable(
  "solver_runtime_builds",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    provenanceKey: text("provenance_key").notNull().unique(),
    buildId: text("build_id").notNull(),
    sourceRevision: text("source_revision"),
    imageDigest: text("image_digest"),
    applicationSourceSha256: text("application_source_sha256"),
    packageSha256: text("package_sha256"),
    binarySha256: text("binary_sha256"),
    architecture: text("architecture"),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    ownerUq: unique("solver_runtime_builds_id_implementation_uq").on(
      t.id,
      t.solverImplementationId,
    ),
    provenanceKeyCheck: check(
      "solver_runtime_builds_provenance_key_check",
      sql`${t.provenanceKey} ~ '^[0-9a-f]{64}$'`,
    ),
    applicationSourceSha256Check: check(
      "solver_runtime_builds_application_source_sha256_check",
      sql`${t.applicationSourceSha256} IS NULL OR ${t.applicationSourceSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    imageDigestCheck: check(
      "solver_runtime_builds_image_digest_check",
      sql`${t.imageDigest} IS NULL OR ${t.imageDigest} ~ '^sha256:[0-9a-f]{64}$'`,
    ),
    packageSha256Check: check(
      "solver_runtime_builds_package_sha256_check",
      sql`${t.packageSha256} IS NULL OR ${t.packageSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    binarySha256Check: check(
      "solver_runtime_builds_binary_sha256_check",
      sql`${t.binarySha256} IS NULL OR ${t.binarySha256} ~ '^[0-9a-f]{64}$'`,
    ),
    contentFingerprintCheck: check(
      "solver_runtime_builds_content_fingerprint_check",
      sql`COALESCE(${t.applicationSourceSha256} ~ '^[0-9a-f]{64}$', false)
        OR COALESCE(${t.imageDigest} ~ '^sha256:[0-9a-f]{64}$', false)
        OR COALESCE(${t.packageSha256} ~ '^[0-9a-f]{64}$', false)
        OR COALESCE(${t.binarySha256} ~ '^[0-9a-f]{64}$', false)`,
    ),
    implementationIdx: index("solver_runtime_builds_implementation_idx").on(
      t.solverImplementationId,
      t.createdAt,
    ),
    buildIdIdx: index("solver_runtime_builds_build_id_idx").on(
      t.solverImplementationId,
      t.buildId,
    ),
  }),
);

export const solverExecutionPools = pgTable(
  "solver_execution_pools",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    routingKey: text("routing_key").notNull(),
    capacityKind: text("capacity_kind").notNull().default("cpu_slots"),
    capacityLimit: integer("capacity_limit"),
    enabled: boolean("enabled").notNull().default(false),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    ownerUq: unique("solver_execution_pools_id_implementation_uq").on(
      t.id,
      t.solverImplementationId,
    ),
    routingUq: uniqueIndex("solver_execution_pools_routing_uq").on(
      t.routingKey,
    ),
    implementationIdx: index("solver_execution_pools_implementation_idx").on(
      t.solverImplementationId,
      t.enabled,
    ),
    capacityCheck: check(
      "solver_execution_pools_capacity_check",
      sql`${t.capacityLimit} IS NULL OR ${t.capacityLimit} >= 0`,
    ),
  }),
);

/** Immutable proof that a production canary suite completed through one exact
 * live execution pool and runtime build. The receipt is deliberately stored
 * with its canonical digest: a deploy retry can identify an exact replay, but
 * cannot silently substitute different jobs, artifacts, or executable bytes. */
export const solverEngineCanaryAttestations = pgTable(
  "solver_engine_canary_attestations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    solverRuntimeBuildId: uuid("solver_runtime_build_id")
      .notNull()
      .references(() => solverRuntimeBuilds.id),
    solverExecutionPoolId: uuid("solver_execution_pool_id")
      .notNull()
      .references(() => solverExecutionPools.id),
    receiptSha256: text("receipt_sha256").notNull().unique(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    attestedBy: text("attested_by"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    runtimeBuildOwnerFk: foreignKey({
      columns: [t.solverRuntimeBuildId, t.solverImplementationId],
      foreignColumns: [
        solverRuntimeBuilds.id,
        solverRuntimeBuilds.solverImplementationId,
      ],
      name: "solver_engine_canary_attestations_runtime_owner_fk",
    }),
    executionPoolOwnerFk: foreignKey({
      columns: [t.solverExecutionPoolId, t.solverImplementationId],
      foreignColumns: [
        solverExecutionPools.id,
        solverExecutionPools.solverImplementationId,
      ],
      name: "solver_engine_canary_attestations_pool_owner_fk",
    }),
    receiptSha256Check: check(
      "solver_engine_canary_attestations_receipt_sha256_check",
      sql`${t.receiptSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    implementationCreatedIdx: index(
      "solver_engine_canary_attestations_implementation_created_idx",
    ).on(t.solverImplementationId, t.createdAt),
  }),
);

export const meshProfiles = pgTable("mesh_profiles", {
  id: uuid("id").primaryKey().defaultRandom(),
  slug: text("slug").notNull().unique(),
  name: text("name").notNull(),
  mesher: text("mesher").notNull().default("blockmesh-cgrid"),
  farfieldRadiusChords: doublePrecision("farfield_radius_chords")
    .notNull()
    .default(15),
  wakeLengthChords: doublePrecision("wake_length_chords").notNull().default(12),
  nSurface: integer("n_surface").notNull().default(130),
  nRadial: integer("n_radial").notNull().default(80),
  nWake: integer("n_wake").notNull().default(60),
  targetYPlus: doublePrecision("target_y_plus").notNull().default(1),
  spanChords: doublePrecision("span_chords").notNull().default(0.1),
  isSeeded: boolean("is_seeded").notNull().default(false),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

export const solverProfiles = pgTable(
  "solver_profiles",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .default(DEFAULT_SOLVER_IMPLEMENTATION_ID)
      .references(() => solverImplementations.id),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    turbulenceModel: text("turbulence_model").notNull().default("kOmegaSST"),
    nIterations: integer("n_iterations").notNull().default(3000),
    convergenceTolerance: doublePrecision("convergence_tolerance")
      .notNull()
      .default(1e-5),
    momentumScheme: text("momentum_scheme").notNull().default("linearUpwind"),
    transientCycles: doublePrecision("transient_cycles").notNull().default(10),
    transientDiscardFraction: doublePrecision("transient_discard_fraction")
      .notNull()
      .default(0.4),
    transientMaxCourant: doublePrecision("transient_max_courant")
      .notNull()
      .default(DEFAULT_TRANSIENT_MAX_COURANT),
    /** Experimental FAST wall budget, resolved as immutable solver/numerical
     * configuration. Ordinary profile APIs never accept it; only a
     * point-correction owner can submit a non-null value until a later
     * evidence-backed policy decision promotes it. */
    uransPrecalcBudgetS: integer("urans_precalc_budget_s"),
    uransInitializationIterations: integer("urans_initialization_iterations"),
    localTimeStepSmoothing: doublePrecision("local_time_step_smoothing"),
    isSeeded: boolean("is_seeded").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    implementationIdx: index("solver_profiles_implementation_idx").on(
      t.solverImplementationId,
    ),
    uransPrecalcBudgetCheck: check(
      "solver_profiles_urans_precalc_budget_s_check",
      sql`${t.uransPrecalcBudgetS} IS NULL OR ${t.uransPrecalcBudgetS} BETWEEN 14400 AND 86400`,
    ),
    uransInitializationIterationsCheck: check(
      "solver_profiles_urans_initialization_iterations_check",
      sql`${t.uransInitializationIterations} IS NULL OR ${t.uransInitializationIterations} BETWEEN 50 AND 20000`,
    ),
    localTimeStepSmoothingCheck: check(
      "solver_profiles_local_time_step_smoothing_check",
      sql`${t.localTimeStepSmoothing} IS NULL OR ${t.localTimeStepSmoothing} BETWEEN 0 AND 1`,
    ),
  }),
);

export const schedulingProfiles = pgTable("scheduling_profiles", {
  id: uuid("id").primaryKey().defaultRandom(),
  slug: text("slug").notNull().unique(),
  name: text("name").notNull(),
  schedulingPolicy: text("scheduling_policy").notNull().default("auto"),
  cpuBudget: integer("cpu_budget"),
  caseConcurrency: integer("case_concurrency"),
  solverProcesses: integer("solver_processes"),
  isSeeded: boolean("is_seeded").notNull().default(false),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

export const outputProfiles = pgTable("output_profiles", {
  id: uuid("id").primaryKey().defaultRandom(),
  slug: text("slug").notNull().unique(),
  name: text("name").notNull(),
  writeImages: jsonb("write_images")
    .$type<string[]>()
    .notNull()
    .default([...ALL_IMAGE_FIELDS]),
  imageZoomChords: doublePrecision("image_zoom_chords").notNull().default(2),
  isSeeded: boolean("is_seeded").notNull().default(false),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

export const sweepDefinitions = pgTable("sweep_definitions", {
  id: uuid("id").primaryKey().defaultRandom(),
  slug: text("slug").notNull().unique(),
  name: text("name").notNull(),
  aoaStart: doublePrecision("aoa_start").notNull().default(-8),
  aoaStop: doublePrecision("aoa_stop").notNull().default(20),
  aoaStep: doublePrecision("aoa_step").notNull().default(1),
  aoaList: jsonb("aoa_list").$type<number[] | null>(),
  isSeeded: boolean("is_seeded").notNull().default(false),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

// ---------------------------------------------------------------------------
// Deprecated compatibility bridge. New code composes simulation presets from
// the profile tables above and references immutable preset revisions. This
// table remains only to preserve old foreign keys/API compatibility during the
// migration window.
// ---------------------------------------------------------------------------
export const boundaryConditions = pgTable(
  "boundary_conditions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    mediumId: uuid("medium_id")
      .notNull()
      .references(() => mediums.id),
    reynolds: bigint("reynolds", { mode: "number" }).notNull(),
    referenceChordM: doublePrecision("reference_chord_m")
      .notNull()
      .default(1.0),
    temperatureK: doublePrecision("temperature_k").notNull().default(288.15),
    pressurePa: doublePrecision("pressure_pa").notNull().default(101325),
    speedMps: doublePrecision("speed_mps").notNull().default(50),
    density: doublePrecision("density").notNull().default(1.225),
    dynamicViscosity: doublePrecision("dynamic_viscosity")
      .notNull()
      .default(1.789e-5),
    kinematicViscosity: doublePrecision("kinematic_viscosity")
      .notNull()
      .default(1.46e-5),
    mach: doublePrecision("mach"),
    // turbulence
    turbulenceModel: text("turbulence_model").notNull().default("kOmegaSST"),
    turbulenceIntensity: doublePrecision("turbulence_intensity")
      .notNull()
      .default(0.001),
    viscosityRatio: doublePrecision("viscosity_ratio").notNull().default(10),
    // roughness
    sandGrainHeight: doublePrecision("sand_grain_height").notNull().default(0),
    roughnessConstant: doublePrecision("roughness_constant")
      .notNull()
      .default(0.5),
    // mesh
    mesher: text("mesher").notNull().default("blockmesh-cgrid"),
    farfieldRadiusChords: doublePrecision("farfield_radius_chords")
      .notNull()
      .default(15),
    wakeLengthChords: doublePrecision("wake_length_chords")
      .notNull()
      .default(12),
    nSurface: integer("n_surface").notNull().default(130),
    nRadial: integer("n_radial").notNull().default(80),
    nWake: integer("n_wake").notNull().default(60),
    targetYPlus: doublePrecision("target_y_plus").notNull().default(1),
    spanChords: doublePrecision("span_chords").notNull().default(0.1),
    // solver
    nIterations: integer("n_iterations").notNull().default(3000),
    convergenceTolerance: doublePrecision("convergence_tolerance")
      .notNull()
      .default(1e-5),
    momentumScheme: text("momentum_scheme").notNull().default("linearUpwind"),
    transientCycles: doublePrecision("transient_cycles").notNull().default(10),
    transientDiscardFraction: doublePrecision("transient_discard_fraction")
      .notNull()
      .default(0.4),
    transientMaxCourant: doublePrecision("transient_max_courant")
      .notNull()
      .default(DEFAULT_TRANSIENT_MAX_COURANT),
    writeImages: jsonb("write_images")
      .$type<string[]>()
      .notNull()
      .default([...ALL_IMAGE_FIELDS]),
    imageZoomChords: doublePrecision("image_zoom_chords").notNull().default(2),
    // scheduling
    schedulingPolicy: text("scheduling_policy").notNull().default("auto"),
    cpuBudget: integer("cpu_budget"),
    caseConcurrency: integer("case_concurrency"),
    solverProcesses: integer("solver_processes"),
    // sweep definition
    aoaStart: doublePrecision("aoa_start").notNull().default(-8),
    aoaStop: doublePrecision("aoa_stop").notNull().default(20),
    aoaStep: doublePrecision("aoa_step").notNull().default(1),
    aoaList: jsonb("aoa_list").$type<number[] | null>(),
    enabled: boolean("enabled").notNull().default(true),
    isSeeded: boolean("is_seeded").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    mediumIdx: index("bc_medium_idx").on(t.mediumId),
    reIdx: index("bc_reynolds_idx").on(t.reynolds),
    enabledIdx: index("bc_enabled_idx").on(t.enabled),
  }),
);

export const simulationPresets = pgTable(
  "simulation_presets",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull().unique(),
    name: text("name").notNull(),
    operatingConditionId: uuid("operating_condition_id").references(
      () => operatingConditions.id,
    ),
    flowConditionId: uuid("flow_condition_id")
      .notNull()
      .references(() => flowConditions.id),
    referenceGeometryProfileId: uuid("reference_geometry_profile_id")
      .notNull()
      .references(() => referenceGeometryProfiles.id),
    boundaryProfileId: uuid("boundary_profile_id")
      .notNull()
      .references(() => boundaryProfiles.id),
    meshProfileId: uuid("mesh_profile_id")
      .notNull()
      .references(() => meshProfiles.id),
    uransMeshProfileId: uuid("urans_mesh_profile_id").references(
      () => meshProfiles.id,
    ),
    uransPrecalcMeshProfileId: uuid("urans_precalc_mesh_profile_id").references(
      () => meshProfiles.id,
    ),
    solverProfileId: uuid("solver_profile_id")
      .notNull()
      .references(() => solverProfiles.id),
    schedulingProfileId: uuid("scheduling_profile_id")
      .notNull()
      .references(() => schedulingProfiles.id),
    outputProfileId: uuid("output_profile_id")
      .notNull()
      .references(() => outputProfiles.id),
    sweepDefinitionId: uuid("sweep_definition_id")
      .notNull()
      .references(() => sweepDefinitions.id),
    legacyBoundaryConditionId: uuid("legacy_boundary_condition_id").references(
      () => boundaryConditions.id,
    ),
    targetScope: presetTargetScopeEnum("target_scope").notNull().default("all"),
    // library | campaign — set ONCE at INSERT, never reassigned. No campaignId
    // column: campaign linkage is many-to-many via sim_campaign_conditions.
    origin: text("origin").notNull().default("library"),
    enabled: boolean("enabled").notNull().default(true),
    isSeeded: boolean("is_seeded").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    enabledIdx: index("simulation_presets_enabled_idx").on(t.enabled),
    flowConditionIdx: index("simulation_presets_flow_condition_idx").on(
      t.flowConditionId,
    ),
    referenceGeometryIdx: index("simulation_presets_reference_geometry_idx").on(
      t.referenceGeometryProfileId,
    ),
    legacyBcIdx: index("simulation_presets_legacy_bc_idx").on(
      t.legacyBoundaryConditionId,
    ),
  }),
);

export const simulationPresetAirfoilTargets = pgTable(
  "simulation_preset_airfoil_targets",
  {
    presetId: uuid("preset_id")
      .notNull()
      .references(() => simulationPresets.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.presetId, t.airfoilId] }),
    presetIdx: index("simulation_preset_targets_preset_idx").on(t.presetId),
    airfoilIdx: index("simulation_preset_targets_airfoil_idx").on(t.airfoilId),
  }),
);

export const simulationPresetRevisions = pgTable(
  "simulation_preset_revisions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    presetId: uuid("preset_id")
      .notNull()
      .references(() => simulationPresets.id, { onDelete: "cascade" }),
    revisionNumber: integer("revision_number").notNull(),
    signatureHash: text("signature_hash").notNull(),
    reynolds: bigint("reynolds", { mode: "number" }).notNull(),
    mach: doublePrecision("mach"),
    referenceLengthM: doublePrecision("reference_length_m").notNull(),
    snapshot: jsonb("snapshot").$type<Record<string, unknown>>().notNull(),
    // Historical snapshots did not record an implementation. Migration 0065
    // associates those rows with the explicit legacy/unknown identity without
    // rewriting their immutable JSON or claiming an exact release/build.
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .default(LEGACY_UNKNOWN_SOLVER_IMPLEMENTATION_ID)
      .references(() => solverImplementations.id),
    // sha256 over ONLY the physics+numerics snapshot blocks (see
    // physicsHashForSnapshot in simulation-setup.ts). Nullable until backfilled.
    physicsHash: text("physics_hash"),
    // Versioned compatibility includes the logical solver implementation and
    // numerics revision. Runtime build and execution pool are intentionally
    // excluded. Nullable until lazily derived from an immutable snapshot.
    methodCompatibilityHashVersion: integer(
      "method_compatibility_hash_version",
    ),
    methodCompatibilityHash: text("method_compatibility_hash"),
    // Deterministic canonical-revision election per physicsHash: the campaign
    // launch materializer reuses the canonical row (prefer enabled-preset
    // revision, else oldest createdAt, tie-break lowest id).
    isCanonicalPhysics: boolean("is_canonical_physics")
      .notNull()
      .default(false),
    isCanonicalMethod: boolean("is_canonical_method").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    presetIdx: index("simulation_preset_revisions_preset_idx").on(t.presetId),
    airCatalogIdx: index("simulation_preset_revisions_air_catalog_idx")
      .on(t.id)
      .where(sql`${t.snapshot}->'flowState'->>'mediumSlug' = 'air'`),
    reynoldsIdx: index("simulation_preset_revisions_reynolds_idx").on(
      t.reynolds,
    ),
    signatureUq: uniqueIndex("simulation_preset_revisions_signature_uq").on(
      t.presetId,
      t.signatureHash,
    ),
    revisionUq: uniqueIndex("simulation_preset_revisions_revision_uq").on(
      t.presetId,
      t.revisionNumber,
    ),
    physicsHashIdx: index("simulation_preset_revisions_physics_hash_idx").on(
      t.physicsHash,
    ),
    methodCompatibilityHashIdx: index(
      "simulation_preset_revisions_method_compatibility_hash_idx",
    ).on(t.methodCompatibilityHashVersion, t.methodCompatibilityHash),
    canonicalPhysicsUq: uniqueIndex(
      "simulation_preset_revisions_canonical_physics_uq",
    )
      .on(t.physicsHash)
      .where(sql`${t.isCanonicalPhysics}`),
    canonicalMethodUq: uniqueIndex(
      "simulation_preset_revisions_canonical_method_uq",
    )
      .on(t.methodCompatibilityHashVersion, t.methodCompatibilityHash)
      .where(sql`${t.isCanonicalMethod}`),
    methodHashShapeCheck: check(
      "simulation_preset_revisions_method_hash_shape_check",
      sql`(${t.methodCompatibilityHashVersion} IS NULL AND ${t.methodCompatibilityHash} IS NULL) OR (${t.methodCompatibilityHashVersion} > 0 AND ${t.methodCompatibilityHash} ~ '^[0-9a-f]{64}$')`,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 5. Result attempts — immutable-ish solver evidence snapshots. Declared
//    before results so the canonical result can express a composite
//    (attempt_id, result_id) ownership FK without a schema-only cycle.
// ---------------------------------------------------------------------------
export const resultAttempts = pgTable(
  "result_attempts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "cascade",
    }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    bcId: uuid("bc_id")
      .notNull()
      .references(() => boundaryConditions.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid(
      "simulation_preset_revision_id",
    ).references(() => simulationPresetRevisions.id),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    simJobId: uuid("sim_job_id").references((): AnyPgColumn => simJobs.id, {
      onDelete: "set null",
    }),
    engineJobId: text("engine_job_id"),
    engineCaseSlug: text("engine_case_slug"),
    methodKey: text("method_key"),
    solverImplementationId: uuid("solver_implementation_id").references(
      () => solverImplementations.id,
    ),
    solverRuntimeBuildId: uuid("solver_runtime_build_id").references(
      () => solverRuntimeBuilds.id,
    ),
    status: resultStatusEnum("status").notNull().default("done"),
    source: dataSourceEnum("source").notNull().default("solved"),
    regime: regimeEnum("regime"),
    validForPolar: boolean("valid_for_polar").notNull().default(false),
    cl: doublePrecision("cl"),
    cd: doublePrecision("cd"),
    cm: doublePrecision("cm"),
    clCd: doublePrecision("cl_cd"),
    clStd: doublePrecision("cl_std"),
    cdStd: doublePrecision("cd_std"),
    cmStd: doublePrecision("cm_std"),
    stalled: boolean("stalled").notNull().default(false),
    unsteady: boolean("unsteady").notNull().default(false),
    converged: boolean("converged").notNull().default(false),
    finalResidual: doublePrecision("final_residual"),
    iterations: integer("iterations"),
    yPlusAvg: doublePrecision("y_plus_avg"),
    yPlusMax: doublePrecision("y_plus_max"),
    nCells: integer("n_cells"),
    firstOrderFallback: boolean("first_order_fallback")
      .notNull()
      .default(false),
    strouhal: doublePrecision("strouhal"),
    error: text("error"),
    /** Engine per-attempt non-fatal quality warnings (PolarPoint.quality_warnings)
     *  — the honest "why" lines on the point-story timeline. NULL on pre-0030
     *  attempts (no backfill; absence is shown as absence). */
    qualityWarnings: text("quality_warnings").array(),
    evidencePayload: jsonb("evidence_payload"),
    /** 0208 exact original and immutable representation-event pointers. */
    evidenceArchiveId: uuid("evidence_archive_id"),
    evidenceStorageEventId: uuid("evidence_storage_event_id"),
    solvedAt: ts(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    resultIdx: index("result_attempts_result_idx").on(t.resultId),
    airfoilBcIdx: index("result_attempts_airfoil_bc_idx").on(
      t.airfoilId,
      t.bcId,
    ),
    presetRevisionIdx: index("result_attempts_preset_revision_idx").on(
      t.simulationPresetRevisionId,
    ),
    simJobIdx: index("result_attempts_sim_job_idx").on(t.simJobId),
    solverImplementationIdx: index(
      "result_attempts_solver_implementation_idx",
    ).on(t.solverImplementationId),
    solverRuntimeBuildIdx: index("result_attempts_solver_runtime_build_idx").on(
      t.solverRuntimeBuildId,
    ),
    runtimeBuildOwnerFk: foreignKey({
      columns: [t.solverRuntimeBuildId, t.solverImplementationId],
      foreignColumns: [
        solverRuntimeBuilds.id,
        solverRuntimeBuilds.solverImplementationId,
      ],
      name: "result_attempts_runtime_build_owner_fk",
    }),
    runtimeBuildShapeCheck: check(
      "result_attempts_runtime_build_shape_check",
      sql`${t.solverRuntimeBuildId} IS NULL OR ${t.solverImplementationId} IS NOT NULL`,
    ),
    methodKeyCheck: check(
      "result_attempts_method_key_check",
      sql`${t.methodKey} IS NULL OR btrim(${t.methodKey}) <> ''`,
    ),
    validIdx: index("result_attempts_valid_idx").on(t.validForPolar),
    preciseCandidateIdx: index("result_attempts_precise_candidate_idx")
      .on(t.id, t.resultId, t.simJobId)
      .where(sql`${t.status} = 'done' AND ${t.validForPolar}
        AND (${t.regime} = 'rans' OR ${t.evidencePayload}->>'fidelity' = 'urans_full')`),
    catalogRejectedIdx: index("result_attempts_catalog_rejected_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.status,
      t.source,
      t.regime,
      t.validForPolar,
      t.aoaDeg,
    ),
    attemptUq: uniqueIndex("result_attempts_job_result_aoa_regime_uq").on(
      t.simJobId,
      t.engineJobId,
      t.resultId,
      t.aoaDeg,
      t.regime,
    ),
    ownerUq: unique("result_attempts_id_result_id_uq").on(t.id, t.resultId),
    remoteAttemptUq: uniqueIndex("result_attempts_remote_engine_aoa_regime_uq")
      .on(t.engineJobId, t.aoaDeg, t.regime)
      .where(
        sql`${t.simJobId} IS NULL AND ${t.engineJobId} ~ '^sync:[A-Za-z0-9._-]{1,200}:[A-Za-z0-9._-]{1,200}$'`,
      ),
    remoteRegimeCheck: check(
      "result_attempts_remote_regime_required_check",
      sql`NOT (${t.simJobId} IS NULL AND ${t.engineJobId} ~ '^sync:[A-Za-z0-9._-]{1,200}:[A-Za-z0-9._-]{1,200}$') OR ${t.regime} IS NOT NULL`,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 6. Results — per (airfoil, preset revision, aoa) fact table. `bc_id` is
//    retained during migration as a deprecated compatibility bridge.
// ---------------------------------------------------------------------------
export const results = pgTable(
  "results",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    currentResultAttemptId: uuid("current_result_attempt_id"),
    /**
     * Current coefficient interpretation and the append-only selection event
     * that selected it.  Both are nullable during the migration/dual-read
     * period.  Their composite ownership FKs below forbid cross-result
     * pointers once a versioned interpretation is selected.
     */
    currentResultInterpretationId: uuid("current_result_interpretation_id"),
    currentCanonicalSelectionId: uuid("current_canonical_selection_id"),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    bcId: uuid("bc_id")
      .notNull()
      .references(() => boundaryConditions.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid(
      "simulation_preset_revision_id",
    ).references(() => simulationPresetRevisions.id),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    status: resultStatusEnum("status").notNull().default("pending"),
    source: dataSourceEnum("source").notNull().default("queued"),
    regime: regimeEnum("regime"),
    // derived operating point at solve time
    reynolds: bigint("reynolds", { mode: "number" }),
    speed: doublePrecision("speed"),
    chord: doublePrecision("chord"),
    mach: doublePrecision("mach"),
    // PolarPoint payload
    cl: doublePrecision("cl"),
    cd: doublePrecision("cd"),
    cm: doublePrecision("cm"),
    clCd: doublePrecision("cl_cd"),
    clStd: doublePrecision("cl_std"),
    cdStd: doublePrecision("cd_std"),
    cmStd: doublePrecision("cm_std"),
    stalled: boolean("stalled").notNull().default(false),
    unsteady: boolean("unsteady").notNull().default(false),
    converged: boolean("converged").notNull().default(false),
    finalResidual: doublePrecision("final_residual"),
    iterations: integer("iterations"),
    yPlusAvg: doublePrecision("y_plus_avg"),
    yPlusMax: doublePrecision("y_plus_max"),
    nCells: integer("n_cells"),
    firstOrderFallback: boolean("first_order_fallback")
      .notNull()
      .default(false),
    strouhal: doublePrecision("strouhal"),
    error: text("error"),
    /** Engine per-point non-fatal quality warnings (PolarPoint.quality_warnings),
     *  persisted at ingest. NULL on pre-0030 rows — honest absence, no backfill. */
    qualityWarnings: text("quality_warnings").array(),
    /** URANS frame-track contract payload (PolarPoint.frame_track, migration
     *  0032): period-locked recording window, time-weighted stats, <=120
     *  frame samples, image_pattern. Persisted verbatim (snake_case engine
     *  shape). NULL = steady/no-shedding point OR legacy pre-contract
     *  evidence — the classifier's stationarity gate applies only to non-NULL
     *  values, so history is never mass-rejected by deploy. */
    frameTrack: jsonb("frame_track"),
    /** Migration 0206: a pointer means frameTrack retains compact metadata;
     * canonical row readers restore the exact original generation first. */
    frameTrackArchiveId: uuid("frame_track_archive_id"),
    frameTrackSubtreeId: uuid("frame_track_subtree_id").references((): AnyPgColumn => resultHistorySubtreeRefs.id),
    /** Fidelity ladder tier this row's evidence was solved at (contract 3,
     *  migration 0034): 'rans' | 'urans_precalc' | 'urans_full'. Echoed by the
     *  engine on PolarPoint.fidelity; backfill graded pre-ladder urans rows
     *  'urans_full' and steady rows 'rans'. NULL = unsolved row. */
    fidelity: text("fidelity"),
    /** Oscillating-averaged steady solve evidence (contract 2, migration
     *  0034): { iterations[], cl[], cd[], cm[], window{start_iter,end_iter},
     *  mean_stable, note }, <=2000 samples downsampled engine-side. NULL =
     *  classic pointwise convergence or legacy pre-contract evidence.
     *  result_attempts carry it inside evidence_payload (whole PolarPoint). */
    steadyHistory: jsonb("steady_history"),
    steadyHistoryArchiveId: uuid("steady_history_archive_id"),
    steadyHistorySubtreeId: uuid("steady_history_subtree_id").references((): AnyPgColumn => resultHistorySubtreeRefs.id),
    /** Auto-retry-once marker (migration 0036): set when the sweeper's
     *  crash-class auto-retry requeued this cell after a failed ingest. A row
     *  that fails AGAIN with this set stays terminal/unavailable instead of a
     *  second silent retry or a human-review chore. Deliberately NEVER written by the ingest upsert
     *  (absent from its SET list), so it survives re-ingest of the same
     *  failed job. NULL = never auto-retried. */
    autoRetriedAt: timestamp("auto_retried_at", { withTimezone: true }),
    // linkage to the engine run
    simJobId: uuid("sim_job_id").references((): AnyPgColumn => simJobs.id, {
      onDelete: "set null",
    }),
    engineJobId: text("engine_job_id"),
    engineCaseSlug: text("engine_case_slug"),
    methodKey: text("method_key"),
    solverImplementationId: uuid("solver_implementation_id").references(
      () => solverImplementations.id,
    ),
    solverRuntimeBuildId: uuid("solver_runtime_build_id").references(
      () => solverRuntimeBuilds.id,
    ),
    priority: integer("priority").notNull().default(0),
    solvedAt: ts(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    runtimeBuildOwnerFk: foreignKey({
      columns: [t.solverRuntimeBuildId, t.solverImplementationId],
      foreignColumns: [
        solverRuntimeBuilds.id,
        solverRuntimeBuilds.solverImplementationId,
      ],
      name: "results_runtime_build_owner_fk",
    }),
    runtimeBuildShapeCheck: check(
      "results_runtime_build_shape_check",
      sql`${t.solverRuntimeBuildId} IS NULL OR ${t.solverImplementationId} IS NOT NULL`,
    ),
    methodKeyCheck: check(
      "results_method_key_check",
      sql`${t.methodKey} IS NULL OR btrim(${t.methodKey}) <> ''`,
    ),
    currentAttemptOwnerFk: foreignKey({
      columns: [t.currentResultAttemptId, t.id],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "results_current_attempt_owner_fk",
    }).onDelete("no action"),
    currentAttemptIdx: index("results_current_attempt_idx").on(
      t.currentResultAttemptId,
    ),
    // Migration 0206 owns the two reverse composite archive-owner FKs. Keep
    // those migration-only to avoid a results <-> archive inference cycle.
    resultHistoryInlineScanIdx: index("result_history_inline_scan_idx")
      .on(t.id)
      .where(sql`(${t.steadyHistory} IS NOT NULL AND ${t.steadyHistoryArchiveId} IS NULL)
        OR (${t.frameTrack} IS NOT NULL AND ${t.frameTrackArchiveId} IS NULL)`),
    // Migration 0096 owns the composite current-interpretation/current-
    // selection FKs.  Keeping those two reverse FKs migration-only avoids a
    // recursive Drizzle table inference cycle (`results` <- interpretations
    // <- selections <- results), just as solver_evidence_archives keeps its
    // self-referential ownership FK migration-only.
    currentInterpretationIdx: index("results_current_interpretation_idx").on(
      t.currentResultInterpretationId,
    ),
    currentCanonicalSelectionIdx: index(
      "results_current_canonical_selection_idx",
    ).on(t.currentCanonicalSelectionId),
    naturalUq: uniqueIndex("results_revision_natural_uq").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.aoaDeg,
    ),
    airfoilBcIdx: index("results_airfoil_bc_idx").on(t.airfoilId, t.bcId),
    bcIdx: index("results_bc_idx").on(t.bcId),
    presetRevisionIdx: index("results_preset_revision_idx").on(
      t.simulationPresetRevisionId,
    ),
    statusIdx: index("results_status_idx").on(t.status),
    simJobIdx: index("results_sim_job_idx").on(t.simJobId),
    engineJobIdx: index("results_engine_job_idx").on(t.engineJobId),
    catalogMetricsIdx: index("results_catalog_metrics_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.status,
      t.source,
      t.regime,
      t.aoaDeg,
    ),
    updatedAtIdIdx: index("results_updated_at_id_idx").on(
      sql`${t.updatedAt} DESC`,
      sql`${t.id} DESC`,
    ),
  }),
);

/** Durable execution policy for answered engine submit failures. Kept
 * separate from canonical solver results: no row here claims that OpenFOAM
 * ran or that coefficient evidence exists. */
export const simResultSubmitRetries = pgTable(
  "sim_result_submit_retries",
  {
    resultId: uuid("result_id")
      .primaryKey()
      .references(() => results.id, { onDelete: "cascade" }),
    // retry_wait | blocked
    state: text("state").notNull(),
    /** Number of automatic answered-5xx retries consumed (0 or 1). */
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true }),
    lastHttpStatus: integer("last_http_status"),
    lastError: text("last_error").notNull(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    stateCheck: check(
      "sim_result_submit_retries_state_check",
      sql`${t.state} IN ('retry_wait', 'blocked')`,
    ),
    attemptCheck: check(
      "sim_result_submit_retries_attempt_check",
      sql`${t.attemptCount} BETWEEN 0 AND 1`,
    ),
    stateShapeCheck: check(
      "sim_result_submit_retries_state_shape_check",
      sql`(
        (${t.state} = 'retry_wait' AND ${t.attemptCount} = 1 AND ${t.nextAttemptAt} IS NOT NULL)
        OR (${t.state} = 'blocked' AND ${t.nextAttemptAt} IS NULL)
      )`,
    ),
    readyIdx: index("sim_result_submit_retries_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 7. Field extents, shared track color scales, and result media.
// ---------------------------------------------------------------------------
export const fieldColorScales = pgTable(
  "field_color_scales",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    field: text("field").notNull(),
    renderProfileKey: text("render_profile_key")
      .notNull()
      .default("default:v1:zoom2"),
    scalePolicy: text("scale_policy").notNull(),
    vmin: doublePrecision("vmin").notNull(),
    vmax: doublePrecision("vmax").notNull(),
    evidenceSignature: text("evidence_signature").notNull(),
    status: colorScaleStatusEnum("status").notNull().default("active"),
    version: integer("version").notNull(),
    active: boolean("active").notNull().default(true),
    failureReason: text("failure_reason"),
    /** FAILED render attempts for this scale row; the sweeper retries
     *  status='failed' rows until this reaches MAX_SCALE_RENDER_ATTEMPTS. */
    renderAttempts: integer("render_attempts").notNull().default(0),
    createdAt: ts().notNull().defaultNow(),
    activatedAt: ts(),
  },
  (t) => ({
    scopeIdx: index("field_color_scales_scope_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.field,
      t.renderProfileKey,
    ),
    activeUq: uniqueIndex("field_color_scales_active_uq")
      .on(
        t.airfoilId,
        t.simulationPresetRevisionId,
        t.field,
        t.renderProfileKey,
      )
      .where(sql`${t.active}`),
    versionUq: uniqueIndex("field_color_scales_version_uq").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.field,
      t.renderProfileKey,
      t.version,
    ),
  }),
);

export const resultFieldExtents = pgTable(
  "result_field_extents",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id"),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    field: text("field").notNull(),
    renderProfileKey: text("render_profile_key")
      .notNull()
      .default("default:v1:zoom2"),
    vmin: doublePrecision("vmin").notNull(),
    vmax: doublePrecision("vmax").notNull(),
    finiteCount: integer("finite_count").notNull(),
    sourceTimeStart: doublePrecision("source_time_start"),
    sourceTimeEnd: doublePrecision("source_time_end"),
    evidenceSha256: text("evidence_sha256").notNull(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_field_extents_attempt_owner_fk",
    }).onDelete("cascade"),
    resultIdx: index("result_field_extents_result_idx").on(t.resultId),
    attemptIdx: index("result_field_extents_attempt_idx").on(t.resultAttemptId),
    scopeIdx: index("result_field_extents_scope_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.field,
      t.renderProfileKey,
    ),
    attemptUq: uniqueIndex("result_field_extents_attempt_field_uq")
      .on(t.resultAttemptId, t.field, t.renderProfileKey)
      .where(sql`${t.resultAttemptId} IS NOT NULL`),
    legacyResultUq: uniqueIndex("result_field_extents_legacy_result_field_uq")
      .on(t.resultId, t.field, t.renderProfileKey)
      .where(sql`${t.resultAttemptId} IS NULL`),
  }),
);

/** Immutable field availability derived from an exact solver manifest and the
 * engine-shipped media for that same attempt. This is intentionally separate
 * from numeric result_field_extents: delivery may use this cheap inventory
 * while a terminal media-repair worker computes presentation ranges. */
export const resultEvidenceFieldInventory = pgTable(
  "result_evidence_field_inventory",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    field: text("field").notNull(),
    roles: jsonb("roles").$type<string[]>().notNull().default([]),
    evidenceSha256: text("evidence_sha256").notNull(),
    source: text("source").notNull().default("engine_manifest"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_evidence_field_inventory_attempt_owner_fk",
    }).onDelete("cascade"),
    resultIdx: index("result_evidence_field_inventory_result_idx").on(
      t.resultId,
    ),
    attemptIdx: index("result_evidence_field_inventory_attempt_idx").on(
      t.resultAttemptId,
    ),
    fieldUq: uniqueIndex("result_evidence_field_inventory_attempt_field_uq").on(
      t.resultAttemptId,
      t.field,
    ),
  }),
);

export const resultMedia = pgTable(
  "result_media",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id"),
    kind: mediaKindEnum("kind").notNull(),
    field: text("field"),
    role: mediaRoleEnum("role").notNull(),
    storageKey: text("storage_key").notNull(),
    mimeType: text("mime_type").notNull(),
    width: integer("width"),
    height: integer("height"),
    frameCount: integer("frame_count"),
    durationS: doublePrecision("duration_s"),
    colorScaleId: uuid("color_scale_id").references(() => fieldColorScales.id, {
      onDelete: "set null",
    }),
    colorScaleVersion: integer("color_scale_version"),
    scaleVmin: doublePrecision("scale_vmin"),
    scaleVmax: doublePrecision("scale_vmax"),
    scalePolicy: text("scale_policy"),
    renderProfileKey: text("render_profile_key")
      .notNull()
      .default("default:v1:zoom2"),
    /** Manifest checksum whose immutable fields produced this presentation
     * artifact. NULL is legacy/unverified and never satisfies a durable
     * default-media repair obligation. */
    evidenceSha256: text("evidence_sha256"),
    /** Verified artifact identity. NULL marks legacy/unverified media and
     * cannot settle a durable repair. */
    sha256: text("sha256"),
    byteSize: bigint("byte_size", { mode: "number" }),
    engineUrl: text("engine_url"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_media_attempt_owner_fk",
    }).onDelete("cascade"),
    resultIdx: index("result_media_result_idx").on(t.resultId),
    attemptIdx: index("result_media_attempt_idx").on(t.resultAttemptId),
    storageKeyUq: uniqueIndex("result_media_storage_key_uq").on(t.storageKey),
    resultProfileEvidenceIdx: index(
      "result_media_result_profile_evidence_idx",
    ).on(t.resultId, t.renderProfileKey, t.evidenceSha256),
    attemptUq: uniqueIndex("result_media_attempt_role_uq")
      .on(
        t.resultAttemptId,
        t.kind,
        sql`COALESCE(${t.field}, '')`,
        t.role,
        t.renderProfileKey,
      )
      .where(sql`${t.resultAttemptId} IS NOT NULL`),
    legacyResultIdx: index("result_media_legacy_result_role_idx")
      .on(t.resultId, t.kind, t.field, t.role, t.renderProfileKey)
      .where(sql`${t.resultAttemptId} IS NULL`),
  }),
);

/** One immutable content-addressed media object shared by one or more exact
 * result-media rows. The GCS generation is stored explicitly so a later
 * object with the same name can never masquerade as the acknowledged bytes. */
export const resultMediaBlobs = pgTable(
  "result_media_blobs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    backend: solverEvidenceBlobBackendEnum("backend").notNull().default("gcs"),
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    generation: text("generation").notNull(),
    mimeType: text("mime_type").notNull(),
    sha256: text("sha256").notNull(),
    byteSize: bigint("byte_size", { mode: "number" }).notNull(),
    crc32c: text("crc32c").notNull(),
    verifiedAt: ts().notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    gcsIdentityUq: unique("result_media_blobs_gcs_identity_uq").on(
      t.bucket,
      t.objectKey,
      t.generation,
    ),
    contentUq: unique("result_media_blobs_content_uq").on(t.sha256, t.byteSize),
    backendCheck: check(
      "result_media_blobs_backend_check",
      sql`${t.backend} = 'gcs'`,
    ),
    bucketCheck: check(
      "result_media_blobs_bucket_check",
      sql`btrim(${t.bucket}) <> ''`,
    ),
    objectKeyCheck: check(
      "result_media_blobs_object_key_check",
      sql`btrim(${t.objectKey}) <> '' AND ${t.objectKey} NOT LIKE '/%' AND ${t.objectKey} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.objectKey}) = 0`,
    ),
    generationCheck: check(
      "result_media_blobs_generation_check",
      sql`${t.generation} ~ '^[1-9][0-9]{0,19}$'`,
    ),
    mimeTypeCheck: check(
      "result_media_blobs_mime_type_check",
      sql`btrim(${t.mimeType}) <> ''`,
    ),
    sha256Check: check(
      "result_media_blobs_sha256_check",
      sql`${t.sha256} ~ '^[0-9a-f]{64}$'`,
    ),
    byteSizeCheck: check(
      "result_media_blobs_byte_size_check",
      sql`${t.byteSize} > 0`,
    ),
    crc32cCheck: check(
      "result_media_blobs_crc32c_check",
      sql`${t.crc32c} ~ '^[A-Za-z0-9+/]{6}==$'`,
    ),
  }),
);

/** Durable acknowledgement and local-byte reclaim state for one exact media
 * row. Upload/binding commits before local deletion; retries never weaken the
 * immutable object identity. */
export const resultMediaStorageBindings = pgTable(
  "result_media_storage_bindings",
  {
    resultMediaId: uuid("result_media_id")
      .primaryKey()
      .references(() => resultMedia.id, { onDelete: "cascade" }),
    blobId: uuid("blob_id")
      .notNull()
      .references(() => resultMediaBlobs.id, { onDelete: "restrict" }),
    localStorageKey: text("local_storage_key").notNull(),
    state: resultMediaLocalReclaimStateEnum("state")
      .notNull()
      .default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true }),
    claimToken: uuid("claim_token"),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    error: text("error"),
    reclaimedAt: timestamp("reclaimed_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    blobIdx: index("result_media_storage_bindings_blob_idx").on(t.blobId),
    readyIdx: index("result_media_storage_bindings_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    localStorageKeyCheck: check(
      "result_media_storage_bindings_local_key_check",
      sql`btrim(${t.localStorageKey}) <> '' AND ${t.localStorageKey} NOT LIKE '/%' AND ${t.localStorageKey} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.localStorageKey}) = 0`,
    ),
    attemptCountCheck: check(
      "result_media_storage_bindings_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    stateShapeCheck: check(
      "result_media_storage_bindings_state_shape_check",
      sql`(
        (${t.state} = 'running' AND ${t.claimToken} IS NOT NULL AND ${t.claimExpiresAt} IS NOT NULL AND ${t.reclaimedAt} IS NULL)
        OR (${t.state} IN ('pending', 'retry_wait') AND ${t.claimToken} IS NULL AND ${t.claimExpiresAt} IS NULL AND ${t.reclaimedAt} IS NULL)
        OR (${t.state} = 'reclaimed' AND ${t.claimToken} IS NULL AND ${t.claimExpiresAt} IS NULL AND ${t.reclaimedAt} IS NOT NULL)
      )`,
    ),
  }),
);

/** Durable upload discovery/retry state. It is deliberately separate from the
 * immutable blob/binding rows: transport attempts are mutable operations, not
 * stored result evidence. */
export const resultMediaStorageUploads = pgTable(
  "result_media_storage_uploads",
  {
    resultMediaId: uuid("result_media_id")
      .primaryKey()
      .references(() => resultMedia.id, { onDelete: "cascade" }),
    state: resultMediaStorageUploadStateEnum("state")
      .notNull()
      .default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true }),
    claimToken: uuid("claim_token"),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    error: text("error"),
    boundAt: timestamp("bound_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    readyIdx: index("result_media_storage_uploads_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    attemptCountCheck: check(
      "result_media_storage_uploads_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    stateShapeCheck: check(
      "result_media_storage_uploads_state_shape_check",
      sql`(
        (${t.state} = 'running' AND ${t.claimToken} IS NOT NULL AND ${t.claimExpiresAt} IS NOT NULL AND ${t.boundAt} IS NULL)
        OR (${t.state} IN ('pending', 'retry_wait') AND ${t.claimToken} IS NULL AND ${t.claimExpiresAt} IS NULL AND ${t.boundAt} IS NULL)
        OR (${t.state} = 'bound' AND ${t.claimToken} IS NULL AND ${t.claimExpiresAt} IS NULL AND ${t.boundAt} IS NOT NULL)
      )`,
    ),
  }),
);

/**
 * Durable execution/output obligation for rebuilding default media from
 * already-stored solver evidence. This is deliberately separate from
 * `results`, `result_attempts`, and `solver_evidence_artifacts`: retry state,
 * leases, and errors are mutable scheduler metadata, never solver evidence.
 *
 * One row owns the current media obligation for one canonical result. A new
 * evidence signature may reopen a previously completed/blocked obligation;
 * repeated discovery of the same evidence is idempotent.
 */
export const resultMediaRepairs = pgTable(
  "result_media_repairs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    /** Exact immutable solver generation whose raw fields are rendered. */
    resultAttemptId: uuid("result_attempt_id").notNull(),
    // pending | running | retry_wait | done | blocked
    state: text("state").notNull().default("pending"),
    /** Engine job/case + manifest checksum for the evidence being repaired. */
    evidenceSignature: text("evidence_signature").notNull(),
    /** Persisted current provenance: true when the producing work has an
     * independent background owner. It remains true if campaigns also share
     * the result or acquire/release their own associations. */
    backgroundOwner: boolean("background_owner").notNull().default(false),
    attemptCount: integer("attempt_count").notNull().default(0),
    maxAttempts: integer("max_attempts").notNull().default(3),
    /** Explicit operator grant. The coordinated migration adds the composite
     * owner FK to resultMediaSelectedRecoveryGrants separately, avoiding a
     * circular table inference. Ordinary repair workers exclude these rows. */
    selectedRecoveryReceiptId: uuid("selected_recovery_receipt_id"),
    /** Per-lease fencing token; stale renderers cannot settle a newer claim. */
    claimToken: uuid("claim_token"),
    claimedAt: timestamp("claimed_at", { withTimezone: true }),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    lastError: text("last_error"),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    /** Written only after cache/classification/verification/campaign hooks
     * finish. NULL makes a crash after media settlement resumable. */
    downstreamFinalizedAt: timestamp("downstream_finalized_at", {
      withTimezone: true,
    }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_media_repairs_attempt_owner_fk",
    }).onDelete("cascade"),
    resultUq: uniqueIndex("result_media_repairs_result_uq").on(t.resultId),
    selectedRecoveryUq: uniqueIndex("result_media_repairs_selected_recovery_uq").on(t.selectedRecoveryReceiptId)
      .where(sql`${t.selectedRecoveryReceiptId} IS NOT NULL`),
    attemptIdx: index("result_media_repairs_attempt_idx").on(t.resultAttemptId),
    readyIdx: index("result_media_repairs_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    leaseIdx: index("result_media_repairs_lease_idx").on(
      t.state,
      t.claimExpiresAt,
    ),
    stateCheck: check(
      "result_media_repairs_state_check",
      sql`${t.state} IN ('pending', 'running', 'retry_wait', 'done', 'blocked')`,
    ),
    attemptCheck: check(
      "result_media_repairs_attempt_check",
      sql`${t.attemptCount} >= 0 AND ${t.maxAttempts} BETWEEN 1 AND 3 AND ${t.attemptCount} <= ${t.maxAttempts}`,
    ),
  }),
);

/** Append-only operator media correction receipts, separate from scientific
 * evidence and solver-work accounting. The coordinated migration must reject
 * UPDATE/DELETE, add the repair's composite grant-owner FK, and a composite
 * self owner FK from (recoveryReceiptId,repairId,resultId,resultAttemptId) to
 * (id,repairId,resultId,resultAttemptId). Before receipts have no parent.
 * A before receipt authorizes exactly one extra presentation attempt; queued
 * and terminal receipts retain the actual database state after each action. */
export const resultMediaRecoveryReceipts = pgTable(
  "result_media_recovery_receipts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    recoveryReceiptId: uuid("recovery_receipt_id"),
    /** Historical queue identity; receipts survive normal queue retirement. */
    repairId: uuid("repair_id").notNull(),
    resultId: uuid("result_id").notNull().references(() => results.id),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    event: text("event").notNull(),
    payload: jsonb("payload").$type<Record<string, unknown>>().notNull(),
    signature: text("signature").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_media_recovery_receipts_attempt_owner_fk",
    }),
    grantUq: uniqueIndex("result_media_recovery_receipts_grant_uq")
      .on(t.resultAttemptId).where(sql`${t.event} = 'before'`),
    ownerUq: unique("result_media_recovery_receipts_owner_uq").on(t.id,t.repairId,t.resultId,t.resultAttemptId),
    repairIdx: index("result_media_recovery_receipts_repair_idx").on(t.repairId,t.createdAt),
    eventUq: uniqueIndex("result_media_recovery_receipts_event_uq")
      .on(t.recoveryReceiptId, t.event).where(sql`${t.event} IN ('queued','completed','blocked')`),
    eventCheck: check("result_media_recovery_receipts_event_check",
      sql`${t.event} IN ('before', 'queued', 'started', 'completed', 'blocked', 'storage_wait')`),
    ownerCheck: check("result_media_recovery_receipts_owner_check",
      sql`(${t.event} = 'before') = (${t.recoveryReceiptId} IS NULL)`),
    payloadCheck: check("result_media_recovery_receipts_payload_check", sql`jsonb_typeof(${t.payload}) = 'object'`),
    signatureCheck: check("result_media_recovery_receipts_signature_check", sql`${t.signature} ~ '^[0-9a-f]{64}$'`),
  }),
);

/** One mutable extra-attempt budget backed by an immutable before receipt.
 * It never changes the ordinary queue's original three spent attempts. The
 * unique attempt key survives queue retirement; repairId is historical, not
 * a foreign key to a queue row that normal remote delivery may retire.
 *
 * The coordinated migration must make grant identity columns immutable, require
 * its parent receipt's event='before', and permit only attemptCount/updatedAt
 * updates. It must leave the existing max-3 repair constraint unchanged. */
export const resultMediaSelectedRecoveryGrants = pgTable("result_media_selected_recovery_grants", {
  id: uuid("id").primaryKey(),
  repairId: uuid("repair_id").notNull(),
  resultId: uuid("result_id").notNull(),
  resultAttemptId: uuid("result_attempt_id").notNull(),
  attemptCount: integer("attempt_count").notNull().default(0),
  createdAt: timestamp("created_at",{withTimezone:true}).notNull().defaultNow(),
  updatedAt: timestamp("updated_at",{withTimezone:true}).notNull().defaultNow(),
}, t=>({
  receiptOwnerFk: foreignKey({columns:[t.id,t.repairId,t.resultId,t.resultAttemptId],
    foreignColumns:[resultMediaRecoveryReceipts.id,resultMediaRecoveryReceipts.repairId,resultMediaRecoveryReceipts.resultId,resultMediaRecoveryReceipts.resultAttemptId],
    name:"result_media_selected_recovery_grants_receipt_owner_fk"}),
  ownerUq: unique("result_media_selected_recovery_grants_owner_uq").on(t.id,t.repairId,t.resultId,t.resultAttemptId),
  attemptUq: unique("result_media_selected_recovery_grants_attempt_uq").on(t.resultAttemptId),
  attemptsCheck: check("result_media_selected_recovery_grants_attempts_check",sql`${t.attemptCount} BETWEEN 0 AND 1`),
}));

/** Append-only operational proof that an already-rendered rejected attempt's
 * downstream callback is inapplicable. This grants no extra media attempt or
 * scientific acceptance. Migration 0258 checks exact repair/execution owners
 * at insertion and rejects UPDATE, DELETE, and TRUNCATE. The repair queue may
 * later advance to another attempt without changing this historical proof. */
export const rejectedMediaCallbackReceipts = pgTable(
  "rejected_media_callback_receipts",
  {
    repairId: uuid("repair_id").primaryKey(),
    resultId: uuid("result_id").notNull(),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    unitId: uuid("unit_id").notNull(),
    jobId: uuid("job_id").notNull(),
    proofHash: text("proof_hash").notNull(),
    proof: jsonb("proof").$type<Record<string, unknown>>().notNull(),
    settledAt: timestamp("settled_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => ({
    repairFk: foreignKey({
      columns: [t.repairId],
      foreignColumns: [resultMediaRepairs.id],
      name: "rejected_media_callback_receipts_repair_fk",
    }),
    resultFk: foreignKey({
      columns: [t.resultId],
      foreignColumns: [results.id],
      name: "rejected_media_callback_receipts_result_fk",
    }),
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "rejected_media_callback_receipts_attempt_owner_fk",
    }),
    unitFk: foreignKey({
      columns: [t.unitId],
      foreignColumns: [progressiveCfdUnits.id],
      name: "rejected_media_callback_receipts_unit_fk",
    }),
    jobFk: foreignKey({
      columns: [t.jobId],
      foreignColumns: [simJobs.id],
      name: "rejected_media_callback_receipts_job_fk",
    }),
    proofHashUq: unique("rejected_media_callback_receipts_proof_hash_uq").on(t.proofHash),
    proofHashCheck: check("rejected_media_callback_receipts_proof_hash_check",
      sql`${t.proofHash} ~ '^[0-9a-f]{64}$'`),
    proofCheck: check("rejected_media_callback_receipts_proof_check",
      sql`jsonb_typeof(${t.proof}) = 'object'`),
  }),
);

// ---------------------------------------------------------------------------
// 8. Solver evidence artifacts and custom field render cache.
// ---------------------------------------------------------------------------
export const solverEvidenceArtifacts = pgTable(
  "solver_evidence_artifacts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "cascade",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "cascade" },
    ),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simJobId: uuid("sim_job_id").references((): AnyPgColumn => simJobs.id, {
      onDelete: "set null",
    }),
    engineJobId: text("engine_job_id"),
    engineCaseSlug: text("engine_case_slug"),
    methodKey: text("method_key"),
    solverImplementationId: uuid("solver_implementation_id").references(
      () => solverImplementations.id,
    ),
    solverRuntimeBuildId: uuid("solver_runtime_build_id").references(
      () => solverRuntimeBuilds.id,
    ),
    aoaDeg: doublePrecision("aoa_deg"),
    kind: evidenceArtifactKindEnum("kind").notNull(),
    field: text("field"),
    role: text("role"),
    storageKey: text("storage_key").notNull(),
    mimeType: text("mime_type").notNull(),
    sha256: text("sha256").notNull(),
    byteSize: bigint("byte_size", { mode: "number" }).notNull(),
    engineUrl: text("engine_url"),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    runtimeBuildOwnerFk: foreignKey({
      columns: [t.solverRuntimeBuildId, t.solverImplementationId],
      foreignColumns: [
        solverRuntimeBuilds.id,
        solverRuntimeBuilds.solverImplementationId,
      ],
      name: "solver_evidence_artifacts_runtime_build_owner_fk",
    }),
    runtimeBuildShapeCheck: check(
      "solver_evidence_artifacts_runtime_build_shape_check",
      sql`${t.solverRuntimeBuildId} IS NULL OR ${t.solverImplementationId} IS NOT NULL`,
    ),
    methodKeyCheck: check(
      "solver_evidence_artifacts_method_key_check",
      sql`${t.methodKey} IS NULL OR btrim(${t.methodKey}) <> ''`,
    ),
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "solver_evidence_artifacts_attempt_owner_fk",
    }).onDelete("cascade"),
    resultIdx: index("solver_evidence_artifacts_result_idx").on(t.resultId),
    simJobIdx: index("solver_evidence_artifacts_sim_job_idx")
      .on(t.simJobId)
      .where(sql`${t.simJobId} IS NOT NULL`),
    engineJobIdx: index("solver_evidence_artifacts_engine_job_idx")
      .on(t.engineJobId)
      .where(sql`${t.engineJobId} IS NOT NULL`),
    attemptIdx: index("solver_evidence_artifacts_attempt_idx").on(
      t.resultAttemptId,
    ),
    airfoilIdx: index("solver_evidence_artifacts_airfoil_idx").on(
      t.airfoilId,
      t.aoaDeg,
    ),
    blobIdx: index("solver_evidence_artifacts_blob_idx").on(
      t.storageKey,
      t.sha256,
    ),
    solverImplementationIdx: index(
      "solver_evidence_artifacts_solver_implementation_idx",
    ).on(t.solverImplementationId),
    solverRuntimeBuildIdx: index(
      "solver_evidence_artifacts_solver_runtime_build_idx",
    ).on(t.solverRuntimeBuildId),
    idAttemptResultUq: unique(
      "solver_evidence_artifacts_id_attempt_result_uq",
    ).on(t.id, t.resultAttemptId, t.resultId),
    attemptContentUq: uniqueIndex(
      "solver_evidence_artifacts_attempt_content_uq",
    )
      .on(
        t.resultAttemptId,
        t.kind,
        sql`COALESCE(${t.field}, '')`,
        sql`COALESCE(${t.role}, '')`,
        t.storageKey,
        t.sha256,
        sql`COALESCE(${t.metadata} ->> 'frameIndex', '')`,
      )
      .where(sql`${t.resultAttemptId} IS NOT NULL`),
    resultContentUq: uniqueIndex("solver_evidence_artifacts_result_content_uq")
      .on(
        t.resultId,
        t.kind,
        sql`COALESCE(${t.field}, '')`,
        sql`COALESCE(${t.role}, '')`,
        t.storageKey,
        t.sha256,
        sql`COALESCE(${t.metadata} ->> 'frameIndex', '')`,
      )
      .where(sql`${t.resultAttemptId} IS NULL AND ${t.resultId} IS NOT NULL`),
  }),
);

/**
 * One immutable physical evidence archive. Solver implementation, runtime
 * build, numerical method, and exact result ownership deliberately remain on
 * the source solverEvidenceArtifacts row instead of being duplicated here.
 */
export const solverEvidenceBlobs = pgTable(
  "solver_evidence_blobs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    backend: solverEvidenceBlobBackendEnum("backend").notNull(),
    bucket: text("bucket"),
    objectKey: text("object_key").notNull(),
    /** GCS uint64 generation, stored as decimal text to prevent JS rounding. */
    generation: text("generation"),
    compression: solverEvidenceBlobCompressionEnum("compression").notNull(),
    mimeType: text("mime_type").notNull(),
    /** Digest and size of the compressed bytes at the physical location. */
    sha256: text("sha256").notNull(),
    byteSize: bigint("byte_size", { mode: "number" }).notNull(),
    /** Canonical base64 big-endian CRC32C, matching the GCS representation. */
    crc32c: text("crc32c").notNull(),
    /** Digest and size of the decompressed tar stream. */
    uncompressedTarSha256: text("uncompressed_tar_sha256").notNull(),
    uncompressedTarByteSize: bigint("uncompressed_tar_byte_size", {
      mode: "number",
    }).notNull(),
    verifiedAt: ts().notNull(),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    volumeIdentityUq: uniqueIndex("solver_evidence_blobs_volume_identity_uq")
      .on(t.objectKey)
      .where(sql`${t.backend} = 'volume'`),
    gcsIdentityUq: uniqueIndex("solver_evidence_blobs_gcs_identity_uq")
      .on(t.bucket, t.objectKey, t.generation)
      .where(sql`${t.backend} = 'gcs'`),
    contentIdx: index("solver_evidence_blobs_content_idx").on(
      t.sha256,
      t.byteSize,
    ),
    backendShapeCheck: check(
      "solver_evidence_blobs_backend_shape_check",
      sql`(
        (${t.backend} = 'volume' AND ${t.bucket} IS NULL AND ${t.generation} IS NULL)
        OR (${t.backend} = 'gcs' AND btrim(COALESCE(${t.bucket}, '')) <> '' AND ${t.generation} ~ '^[1-9][0-9]{0,19}$')
      )`,
    ),
    objectKeyCheck: check(
      "solver_evidence_blobs_object_key_check",
      sql`btrim(${t.objectKey}) <> '' AND ${t.objectKey} NOT LIKE '/%' AND ${t.objectKey} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.objectKey}) = 0`,
    ),
    mimeTypeCheck: check(
      "solver_evidence_blobs_mime_type_check",
      sql`btrim(${t.mimeType}) <> ''`,
    ),
    sha256Check: check(
      "solver_evidence_blobs_sha256_check",
      sql`${t.sha256} ~ '^[0-9a-f]{64}$'`,
    ),
    byteSizeCheck: check(
      "solver_evidence_blobs_byte_size_check",
      sql`${t.byteSize} > 0`,
    ),
    crc32cCheck: check(
      "solver_evidence_blobs_crc32c_check",
      sql`${t.crc32c} ~ '^[A-Za-z0-9+/]{6}==$'`,
    ),
    tarSha256Check: check(
      "solver_evidence_blobs_tar_sha256_check",
      sql`${t.uncompressedTarSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    tarByteSizeCheck: check(
      "solver_evidence_blobs_tar_byte_size_check",
      sql`${t.uncompressedTarByteSize} > 0`,
    ),
    metadataCheck: check(
      "solver_evidence_blobs_metadata_check",
      sql`jsonb_typeof(${t.metadata}) = 'object'`,
    ),
  }),
);

/**
 * Versioned archive selection for one exact result attempt. The partial
 * unique index permits at most one current archive while retaining immutable
 * superseded generations for audit and rollback.
 */
export const solverEvidenceArchives = pgTable(
  "solver_evidence_archives",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id").notNull(),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    sourceArtifactId: uuid("source_artifact_id").notNull(),
    blobId: uuid("blob_id")
      .notNull()
      .references(() => solverEvidenceBlobs.id),
    state: solverEvidenceArchiveStateEnum("state").notNull().default("current"),
    supersededByArchiveId: uuid("superseded_by_archive_id"),
    supersededAt: ts(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "solver_evidence_archives_attempt_owner_fk",
    }).onDelete("cascade"),
    sourceOwnerFk: foreignKey({
      columns: [t.sourceArtifactId, t.resultAttemptId, t.resultId],
      foreignColumns: [
        solverEvidenceArtifacts.id,
        solverEvidenceArtifacts.resultAttemptId,
        solverEvidenceArtifacts.resultId,
      ],
      name: "solver_evidence_archives_source_owner_fk",
    }).onDelete("cascade"),
    // Migration 0067 adds the composite self-FK
    // (supersededByArchiveId, resultAttemptId) -> (id, resultAttemptId).
    // It is kept migration-only because a self-referential composite FK makes
    // TypeScript infer this table recursively as `any`.
    idAttemptUq: unique("solver_evidence_archives_id_attempt_uq").on(
      t.id,
      t.resultAttemptId,
    ),
    attemptBlobUq: unique("solver_evidence_archives_attempt_blob_uq").on(
      t.resultAttemptId,
      t.blobId,
    ),
    currentAttemptUq: uniqueIndex("solver_evidence_archives_current_attempt_uq")
      .on(t.resultAttemptId)
      .where(sql`${t.state} = 'current'`),
    resultIdx: index("solver_evidence_archives_result_idx").on(
      t.resultId,
      t.resultAttemptId,
    ),
    sourceArtifactIdx: index("solver_evidence_archives_source_artifact_idx").on(
      t.sourceArtifactId,
    ),
    blobIdx: index("solver_evidence_archives_blob_idx").on(t.blobId),
    supersessionShapeCheck: check(
      "solver_evidence_archives_supersession_shape_check",
      sql`(
        (${t.state} = 'current' AND ${t.supersededByArchiveId} IS NULL AND ${t.supersededAt} IS NULL)
        OR (${t.state} = 'superseded' AND ${t.supersededAt} IS NOT NULL)
      )`,
    ),
    noSelfSupersessionCheck: check(
      "solver_evidence_archives_no_self_supersession_check",
      sql`${t.supersededByArchiveId} IS NULL OR ${t.supersededByArchiveId} <> ${t.id}`,
    ),
  }),
);

/** Negative publication evidence. The trigger captures permanent owner and
 * byte identities independently of the mutable canonical result and archive links. */
export const resultWallHolds = pgTable("result_wall_holds", {
  id: uuid("id").primaryKey(),
  resultId: uuid("result_id").notNull(),
  airfoilId: uuid("airfoil_id").notNull(),
  reviewedAttemptId: uuid("reviewed_attempt_id").notNull(),
  reviewSignature: text("review_signature").notNull(),
  members: jsonb("members").$type<Record<string, [string, number]>>(),
  archiveId: uuid("archive_id"),
  memberIds: uuid("member_ids").array(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
}, t => ({
  byResult: index("result_wall_holds_result_idx").on(t.resultId),
  byMesh: index("result_wall_mesh_key_idx").on(t.airfoilId, t.members)
    .where(sql`${t.id}=${t.reviewedAttemptId} AND ${t.members} IS NOT NULL`),
  shape: check("wall_hold_source", sql`(
    (${t.id}=${t.reviewedAttemptId} AND ${t.archiveId} IS NULL AND ${t.memberIds} IS NULL) OR
    (${t.id}<>${t.reviewedAttemptId} AND ${t.archiveId} IS NOT NULL AND ${t.members} IS NOT NULL
      AND ${t.memberIds} IS NOT NULL AND cardinality(${t.memberIds})=3))`),
}));

/** Immutable exclusion receipt. Raw attempts, interpretations and selections remain intact. */
export const resultWallWithdrawals = pgTable("result_wall_withdrawals", {
  resultAttemptId: uuid("result_attempt_id").primaryKey(),
  resultId: uuid("result_id").notNull(),
  reviewSignature: text("review_signature").notNull(),
  auditSha256: text("audit_sha256").notNull(),
  proof: jsonb("proof").$type<Record<string, unknown>>().notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
}, t => ({
  owner: foreignKey({ name: "wall_withdrawal_owner", columns: [t.resultAttemptId, t.resultId],
    foreignColumns: [resultAttempts.id, resultAttempts.resultId] }).onDelete("cascade"),
  byResult: index("result_wall_withdrawals_result_idx").on(t.resultId),
  proofShape: check("wall_withdrawal_proof", sql`COALESCE(
    ${t.reviewSignature} ~ '^[0-9a-f]{64}$' AND ${t.auditSha256} ~ '^[0-9a-f]{64}$'
    AND jsonb_typeof(${t.proof})='object' AND octet_length(${t.proof}::text)<=16384
    AND ${t.proof}->>'resultAttemptId'=${t.resultAttemptId}::text AND ${t.proof}->>'resultId'=${t.resultId}::text
    AND ${t.proof}->>'auditSha256'=${t.auditSha256}
    AND ${t.proof}->>'wallSha256' ~ '^[0-9a-f]{64}$' AND ${t.proof}->>'evidenceSignature' ~ '^[0-9a-f]{64}$'
    AND ${t.proof}->>'sourceSignature' ~ '^[0-9a-f]{64}$'
    AND jsonb_array_length(${t.proof}->'crossedFaces')>0, false)`),
}));

/**
 * Maps an existing logical evidence-artifact row to its relative tar member.
 * The migration owner trigger proves that member and archive share the same
 * exact result attempt, without duplicating runtime identity on this row.
 */
export const solverEvidenceArtifactMembers = pgTable(
  "solver_evidence_artifact_members",
  {
    archiveId: uuid("archive_id")
      .notNull()
      .references(() => solverEvidenceArchives.id, { onDelete: "cascade" }),
    artifactId: uuid("artifact_id")
      .notNull()
      .references(() => solverEvidenceArtifacts.id, { onDelete: "cascade" }),
    memberPath: text("member_path").notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({
      columns: [t.archiveId, t.artifactId],
      name: "solver_evidence_artifact_members_pk",
    }),
    archivePathUq: unique(
      "solver_evidence_artifact_members_archive_path_uq",
    ).on(t.archiveId, t.memberPath),
    artifactIdx: index("solver_evidence_artifact_members_artifact_idx").on(
      t.artifactId,
    ),
    pathCheck: check(
      "solver_evidence_artifact_members_path_check",
      sql`btrim(${t.memberPath}) <> '' AND ${t.memberPath} NOT LIKE '/%' AND ${t.memberPath} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.memberPath}) = 0`,
    ),
  }),
);

// ---------------------------------------------------------------------------
// Versioned coefficient interpretations — immutable reductions of raw solver
// evidence.  These tables intentionally sit beside archive identity rather
// than `results`: a result is a mutable canonical projection, while an
// interpretation is a reproducible scientific claim over one exact attempt.
// ---------------------------------------------------------------------------

/** Immutable reducer policy/build identity.  A changed policy creates a new
 * row and a new interpretation; it never rewrites an older reduction. */
export const resultReducerVersions = pgTable(
  "result_reducer_versions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    reducerKey: text("reducer_key").notNull(),
    reducerVersion: text("reducer_version").notNull(),
    buildId: text("build_id").notNull(),
    policySha256: text("policy_sha256").notNull(),
    policy: jsonb("policy")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    source: text("source").notNull().default("application"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    identityUq: uniqueIndex("result_reducer_versions_identity_uq").on(
      t.reducerKey,
      t.reducerVersion,
      t.buildId,
      t.policySha256,
    ),
    policyShaCheck: check(
      "result_reducer_versions_policy_sha_check",
      sql`${t.policySha256} ~ '^[0-9a-f]{64}$'`,
    ),
    textShapeCheck: check(
      "result_reducer_versions_text_shape_check",
      sql`btrim(${t.reducerKey}) <> '' AND btrim(${t.reducerVersion}) <> '' AND btrim(${t.buildId}) <> '' AND btrim(${t.source}) <> ''`,
    ),
    policyShapeCheck: check(
      "result_reducer_versions_policy_shape_check",
      sql`jsonb_typeof(${t.policy}) = 'object'`,
    ),
  }),
);

/**
 * Actual resolved mesh identity, distinct from requested mesh profile.  A
 * row exists only when exact mesh bytes were reported by the engine or
 * reconstructed from authenticated archived evidence; unknown meshes remain
 * honestly absent rather than sharing a synthetic identity.
 */
export const resultAttemptMeshIdentities = pgTable(
  "result_attempt_mesh_identities",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    fingerprintVersion: integer("fingerprint_version").notNull(),
    contentSha256: text("content_sha256").notNull(),
    recipeSha256: text("recipe_sha256").notNull(),
    resolvedParams: jsonb("resolved_params")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    source: text("source").notNull(),
    sourceEvidenceSignature: text("source_evidence_signature").notNull(),
    sourceArchiveId: uuid("source_archive_id"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_attempt_mesh_identities_attempt_owner_fk",
    }).onDelete("cascade"),
    archiveOwnerFk: foreignKey({
      columns: [t.sourceArchiveId, t.resultAttemptId],
      foreignColumns: [
        solverEvidenceArchives.id,
        solverEvidenceArchives.resultAttemptId,
      ],
      name: "result_attempt_mesh_identities_archive_owner_fk",
    }).onDelete("restrict"),
    attemptFingerprintUq: uniqueIndex(
      "result_attempt_mesh_identities_attempt_fingerprint_uq",
    ).on(t.resultAttemptId, t.fingerprintVersion),
    idAttemptUq: unique("result_attempt_mesh_identities_id_attempt_uq").on(
      t.id,
      t.resultAttemptId,
    ),
    contentIdx: index("result_attempt_mesh_identities_content_idx").on(
      t.fingerprintVersion,
      t.contentSha256,
    ),
    resultIdx: index("result_attempt_mesh_identities_result_idx").on(
      t.resultId,
      t.createdAt,
    ),
    fingerprintVersionCheck: check(
      "result_attempt_mesh_identities_fingerprint_version_check",
      sql`${t.fingerprintVersion} > 0`,
    ),
    shaCheck: check(
      "result_attempt_mesh_identities_sha_check",
      sql`${t.contentSha256} ~ '^[0-9a-f]{64}$' AND ${t.recipeSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    resolvedParamsCheck: check(
      "result_attempt_mesh_identities_resolved_params_check",
      sql`jsonb_typeof(${t.resolvedParams}) = 'object'`,
    ),
    sourceCheck: check(
      "result_attempt_mesh_identities_source_check",
      sql`${t.source} IN ('engine_reported', 'archive_backfill') AND btrim(${t.sourceEvidenceSignature}) <> '' AND ((${t.source} = 'archive_backfill' AND ${t.sourceArchiveId} IS NOT NULL) OR (${t.source} = 'engine_reported' AND ${t.sourceArchiveId} IS NULL))`,
    ),
  }),
);

/**
 * Immutable calculation of coefficients from one exact result attempt and
 * reducer policy. `statistics` contains the complete reproducible vector
 * covariance/CI payload; promoted scalar columns make selected values cheap
 * to project into the legacy `results` read model.
 */
export const resultInterpretations = pgTable(
  "result_interpretations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    reducerVersionId: uuid("reducer_version_id")
      .notNull()
      .references(() => resultReducerVersions.id, { onDelete: "restrict" }),
    meshIdentityId: uuid("mesh_identity_id"),
    sourceArchiveId: uuid("source_archive_id"),
    source: text("source").notNull(),
    inputEvidenceSignature: text("input_evidence_signature").notNull(),
    state: resultInterpretationStateEnum("state").notNull(),
    regime: resultInterpretationRegimeEnum("regime").notNull(),
    continuationReason: text("continuation_reason"),
    terminalReason: text("terminal_reason"),
    selectedWindow: jsonb("selected_window")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    statistics: jsonb("statistics")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    diagnostics: jsonb("diagnostics")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    cl: doublePrecision("cl"),
    cd: doublePrecision("cd"),
    cm: doublePrecision("cm"),
    clCd: doublePrecision("cl_cd"),
    clWaveformRms: doublePrecision("cl_waveform_rms"),
    cdWaveformRms: doublePrecision("cd_waveform_rms"),
    cmWaveformRms: doublePrecision("cm_waveform_rms"),
    clStandardError: doublePrecision("cl_standard_error"),
    cdStandardError: doublePrecision("cd_standard_error"),
    cmStandardError: doublePrecision("cm_standard_error"),
    clCi95Low: doublePrecision("cl_ci95_low"),
    clCi95High: doublePrecision("cl_ci95_high"),
    cdCi95Low: doublePrecision("cd_ci95_low"),
    cdCi95High: doublePrecision("cd_ci95_high"),
    cmCi95Low: doublePrecision("cm_ci95_low"),
    cmCi95High: doublePrecision("cm_ci95_high"),
    clCdCi95Low: doublePrecision("cl_cd_ci95_low"),
    clCdCi95High: doublePrecision("cl_cd_ci95_high"),
    clCdIntervalState: text("cl_cd_interval_state")
      .notNull()
      .default("unavailable"),
    uncertaintyBasis: text("uncertainty_basis")
      .notNull()
      .default("not_available"),
    effectiveBlocks: integer("effective_blocks"),
    maxIatSeconds: doublePrecision("max_iat_seconds"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_interpretations_attempt_owner_fk",
    }).onDelete("cascade"),
    meshOwnerFk: foreignKey({
      columns: [t.meshIdentityId, t.resultAttemptId],
      foreignColumns: [
        resultAttemptMeshIdentities.id,
        resultAttemptMeshIdentities.resultAttemptId,
      ],
      name: "result_interpretations_mesh_owner_fk",
    }).onDelete("restrict"),
    archiveOwnerFk: foreignKey({
      columns: [t.sourceArchiveId, t.resultAttemptId],
      foreignColumns: [
        solverEvidenceArchives.id,
        solverEvidenceArchives.resultAttemptId,
      ],
      name: "result_interpretations_archive_owner_fk",
    }).onDelete("restrict"),
    attemptReducerEvidenceUq: uniqueIndex(
      "result_interpretations_attempt_reducer_evidence_uq",
    ).on(t.resultAttemptId, t.reducerVersionId, t.inputEvidenceSignature),
    idResultUq: unique("result_interpretations_id_result_uq").on(
      t.id,
      t.resultId,
    ),
    idAttemptResultUq: unique("result_interpretations_id_attempt_result_uq").on(
      t.id,
      t.resultAttemptId,
      t.resultId,
    ),
    resultCreatedIdx: index("result_interpretations_result_created_idx").on(
      t.resultId,
      t.createdAt,
    ),
    attemptCreatedIdx: index("result_interpretations_attempt_created_idx").on(
      t.resultAttemptId,
      t.createdAt,
    ),
    stateIdx: index("result_interpretations_state_idx").on(
      t.state,
      t.createdAt,
    ),
    jsonShapeCheck: check(
      "result_interpretations_json_shape_check",
      sql`jsonb_typeof(${t.selectedWindow}) = 'object' AND jsonb_typeof(${t.statistics}) = 'object' AND jsonb_typeof(${t.diagnostics}) = 'object'`,
    ),
    sourceCheck: check(
      "result_interpretations_source_check",
      sql`${t.source} IN ('engine_reported', 'archive_backfill', 'continuation', 'corrective_generation') AND btrim(${t.inputEvidenceSignature}) <> '' AND ((${t.source} = 'archive_backfill' AND ${t.sourceArchiveId} IS NOT NULL) OR (${t.source} <> 'archive_backfill'))`,
    ),
    stateShapeCheck: check(
      "result_interpretations_state_shape_check",
      sql`(
        ${t.state} = 'accepted'
        AND ${t.cl} IS NOT NULL
        AND ${t.cd} IS NOT NULL
        AND ${t.cm} IS NOT NULL
        AND ${t.continuationReason} IS NULL
        AND ${t.terminalReason} IS NULL
      ) OR (
        ${t.state} = 'continuation_required'
        AND btrim(COALESCE(${t.continuationReason}, '')) <> ''
        AND ${t.terminalReason} IS NULL
        AND ${t.cl} IS NULL
        AND ${t.cd} IS NULL
        AND ${t.cm} IS NULL
        AND ${t.clCd} IS NULL
      ) OR (
        ${t.state} = 'terminal_failure'
        AND btrim(COALESCE(${t.terminalReason}, '')) <> ''
        AND ${t.continuationReason} IS NULL
        AND ${t.cl} IS NULL
        AND ${t.cd} IS NULL
        AND ${t.cm} IS NULL
        AND ${t.clCd} IS NULL
      ) OR (
        ${t.state} = 'legacy_uncertified'
        AND ${t.regime} = 'legacy_engine_reported'
        AND ${t.continuationReason} IS NULL
        AND ${t.terminalReason} IS NULL
      )`,
    ),
    intervalStateCheck: check(
      "result_interpretations_cl_cd_interval_state_check",
      sql`${t.clCdIntervalState} IN ('bounded', 'unbounded', 'unavailable')`,
    ),
    uncertaintyBasisCheck: check(
      "result_interpretations_uncertainty_basis_check",
      sql`${t.uncertaintyBasis} IN ('paired_cycles', 'paired_blocks', 'stability_envelope', 'numerical_plateau', 'legacy_engine_reported', 'not_available')`,
    ),
    effectiveBlocksCheck: check(
      "result_interpretations_effective_blocks_check",
      sql`${t.effectiveBlocks} IS NULL OR ${t.effectiveBlocks} >= 0`,
    ),
    maxIatCheck: check(
      "result_interpretations_max_iat_check",
      sql`${t.maxIatSeconds} IS NULL OR ${t.maxIatSeconds} >= 0`,
    ),
  }),
);

/** Immutable per-cycle audit.  The selected suffix, discarded startup cycles,
 * and every corruption reason remain inspectable after a newer reducer ships. */
export const resultInterpretationCycles = pgTable(
  "result_interpretation_cycles",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    resultInterpretationId: uuid("result_interpretation_id").notNull(),
    cycleIndex: integer("cycle_index").notNull(),
    startTimeS: doublePrecision("start_time_s").notNull(),
    endTimeS: doublePrecision("end_time_s").notNull(),
    periodS: doublePrecision("period_s").notNull(),
    disposition:
      resultInterpretationCycleDispositionEnum("disposition").notNull(),
    coefficientSampleCount: integer("coefficient_sample_count").notNull(),
    fieldFrameCount: integer("field_frame_count").notNull(),
    phaseMaxGapFraction: doublePrecision("phase_max_gap_fraction"),
    metrics: jsonb("metrics")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    interpretationOwnerFk: foreignKey({
      columns: [t.resultInterpretationId, t.resultAttemptId, t.resultId],
      foreignColumns: [
        resultInterpretations.id,
        resultInterpretations.resultAttemptId,
        resultInterpretations.resultId,
      ],
      name: "result_interpretation_cycles_interpretation_owner_fk",
    }).onDelete("cascade"),
    interpretationCycleUq: uniqueIndex(
      "result_interpretation_cycles_interpretation_cycle_uq",
    ).on(t.resultInterpretationId, t.cycleIndex),
    attemptIdx: index("result_interpretation_cycles_attempt_idx").on(
      t.resultAttemptId,
      t.cycleIndex,
    ),
    timeShapeCheck: check(
      "result_interpretation_cycles_time_shape_check",
      sql`${t.cycleIndex} >= 0 AND ${t.startTimeS} >= 0 AND ${t.endTimeS} > ${t.startTimeS} AND ${t.periodS} > 0`,
    ),
    countCheck: check(
      "result_interpretation_cycles_count_check",
      sql`${t.coefficientSampleCount} >= 0 AND ${t.fieldFrameCount} >= 0`,
    ),
    gapCheck: check(
      "result_interpretation_cycles_gap_check",
      sql`${t.phaseMaxGapFraction} IS NULL OR (${t.phaseMaxGapFraction} >= 0 AND ${t.phaseMaxGapFraction} <= 1)`,
    ),
    metricsCheck: check(
      "result_interpretation_cycles_metrics_check",
      sql`jsonb_typeof(${t.metrics}) = 'object'`,
    ),
  }),
);

/** Mutable work queue for authenticated archive interpretation/backfill.  It
 * is deliberately not solver evidence: lease and retry fields can change
 * while the resulting interpretation remains append-only. */
export const resultInterpretationBackfillRuns = pgTable(
  "result_interpretation_backfill_runs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    reducerVersionId: uuid("reducer_version_id")
      .notNull()
      .references(() => resultReducerVersions.id, { onDelete: "restrict" }),
    state: text("state").notNull().default("planned"),
    scope: jsonb("scope")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    summary: jsonb("summary")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    requestedBy: text("requested_by").notNull().default("system"),
    startedAt: timestamp("started_at", { withTimezone: true }),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    reducerIdx: index("result_interpretation_backfill_runs_reducer_idx").on(
      t.reducerVersionId,
      t.createdAt,
    ),
    stateIdx: index("result_interpretation_backfill_runs_state_idx").on(
      t.state,
      t.createdAt,
    ),
    stateCheck: check(
      "result_interpretation_backfill_runs_state_check",
      sql`${t.state} IN ('planned', 'running', 'completed', 'failed', 'cancelled')`,
    ),
    jsonShapeCheck: check(
      "result_interpretation_backfill_runs_json_shape_check",
      sql`jsonb_typeof(${t.scope}) = 'object' AND jsonb_typeof(${t.summary}) = 'object'`,
    ),
    requestedByCheck: check(
      "result_interpretation_backfill_runs_requested_by_check",
      sql`btrim(${t.requestedBy}) <> ''`,
    ),
  }),
);

export const resultInterpretationBackfillItems = pgTable(
  "result_interpretation_backfill_items",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    runId: uuid("run_id")
      .notNull()
      .references(() => resultInterpretationBackfillRuns.id, {
        onDelete: "cascade",
      }),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    sourceArchiveId: uuid("source_archive_id"),
    state: text("state").notNull().default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    claimToken: uuid("claim_token"),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    lastError: text("last_error"),
    resultInterpretationId: uuid("result_interpretation_id"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_interpretation_backfill_items_attempt_owner_fk",
    }).onDelete("cascade"),
    archiveOwnerFk: foreignKey({
      columns: [t.sourceArchiveId, t.resultAttemptId],
      foreignColumns: [
        solverEvidenceArchives.id,
        solverEvidenceArchives.resultAttemptId,
      ],
      name: "result_interpretation_backfill_items_archive_owner_fk",
    }).onDelete("restrict"),
    interpretationOwnerFk: foreignKey({
      columns: [t.resultInterpretationId, t.resultAttemptId, t.resultId],
      foreignColumns: [
        resultInterpretations.id,
        resultInterpretations.resultAttemptId,
        resultInterpretations.resultId,
      ],
      name: "result_interpretation_backfill_items_interpretation_owner_fk",
    }).onDelete("restrict"),
    runAttemptUq: uniqueIndex(
      "result_interpretation_backfill_items_run_attempt_uq",
    ).on(t.runId, t.resultAttemptId),
    readyIdx: index("result_interpretation_backfill_items_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    leaseIdx: index("result_interpretation_backfill_items_lease_idx").on(
      t.state,
      t.claimExpiresAt,
    ),
    runIdx: index("result_interpretation_backfill_items_run_idx").on(
      t.runId,
      t.state,
    ),
    stateCheck: check(
      "result_interpretation_backfill_items_state_check",
      sql`${t.state} IN ('pending', 'hydrating', 'reduced', 'missing_evidence', 'continuation_required', 'rerun_required', 'terminal_failure', 'failed', 'abandoned')`,
    ),
    attemptCountCheck: check(
      "result_interpretation_backfill_items_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    leaseShapeCheck: check(
      "result_interpretation_backfill_items_lease_shape_check",
      sql`(
        ${t.state} = 'hydrating'
        AND ${t.claimToken} IS NOT NULL
        AND ${t.claimExpiresAt} IS NOT NULL
      ) OR (
        ${t.state} <> 'hydrating'
        AND ${t.claimToken} IS NULL
        AND ${t.claimExpiresAt} IS NULL
      )`,
    ),
    reducedShapeCheck: check(
      "result_interpretation_backfill_items_reduced_shape_check",
      sql`${t.state} <> 'reduced' OR ${t.resultInterpretationId} IS NOT NULL`,
    ),
  }),
);

/**
 * Mutable scheduler handoff for an authenticated archive interpretation that
 * cannot yet publish a clean URANS window.  This is intentionally separate
 * from both immutable `result_interpretations` and the bounded backfill-run
 * receipt: the same source archive can be revisited by a later reducer run,
 * while the physical recovery must remain one idempotent, auditable action.
 *
 * The action never replaces its source attempt or archive.  A scheduler may
 * attach a new continuation/fresh-generation owner below, but that target is
 * only a pointer to separately immutable solver work.
 */
export const resultInterpretationRecoveryActions = pgTable(
  "result_interpretation_recovery_actions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    sourceArchiveId: uuid("source_archive_id").notNull(),
    inputEvidenceSignature: text("input_evidence_signature").notNull(),
    /** urans_precalc | urans_full — never infer it from a generic regime. */
    fidelity: text("fidelity").notNull(),
    /** continue_exact_case | verify_restart_proof_then_rerun */
    requestedAction: text("requested_action").notNull(),
    /**
     * Exact raw-archive reducer recommendation for a same-case continuation.
     * NULL is retained for historical actions produced before the clean-tail
     * contract and for rerun-required actions, which must not borrow a saved
     * trajectory.
     */
    correctiveTailPeriods: integer("corrective_tail_periods"),
    /**
     * pending -> routing -> routed/waiting/blocked/satisfied.  Lease fields
     * belong here rather than to scientific evidence, so a sweeper restart
     * cannot lose a discovered recovery obligation.
     */
    state: text("state").notNull().default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    claimToken: uuid("claim_token"),
    claimExpiresAt: ts(),
    nextAttemptAt: ts().notNull().defaultNow(),
    targetUransRequestId: uuid("target_urans_request_id").references(
      (): AnyPgColumn => simUransRequests.id,
      { onDelete: "restrict" },
    ),
    targetVerifyQueueId: uuid("target_verify_queue_id").references(
      (): AnyPgColumn => simUransVerifyQueue.id,
      { onDelete: "restrict" },
    ),
    decisionReason: text("decision_reason"),
    lastError: text("last_error"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_interpretation_recovery_actions_attempt_owner_fk",
    }).onDelete("cascade"),
    archiveOwnerFk: foreignKey({
      columns: [t.sourceArchiveId, t.resultAttemptId],
      foreignColumns: [
        solverEvidenceArchives.id,
        solverEvidenceArchives.resultAttemptId,
      ],
      name: "result_interpretation_recovery_actions_archive_owner_fk",
    }).onDelete("restrict"),
    sourceFidelityUq: uniqueIndex(
      "result_interpretation_recovery_actions_source_fidelity_uq",
    ).on(t.resultAttemptId, t.sourceArchiveId, t.fidelity),
    readyIdx: index("result_interpretation_recovery_actions_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    leaseIdx: index("result_interpretation_recovery_actions_lease_idx").on(
      t.state,
      t.claimExpiresAt,
    ),
    requestIdx: index("result_interpretation_recovery_actions_request_idx").on(
      t.targetUransRequestId,
    ),
    verifyIdx: index("result_interpretation_recovery_actions_verify_idx").on(
      t.targetVerifyQueueId,
    ),
    /** One active archive handoff owns one request receipt. Terminal history
     * may retain that pointer for audit, but a replacement archive must never
     * compete with an in-flight physical owner. */
    activeRequestOwnerUq: uniqueIndex("ri_recovery_active_request_owner_uq")
      .on(t.targetUransRequestId)
      .where(
        sql`${t.targetUransRequestId} IS NOT NULL AND ${t.state} IN ('waiting_for_precalc', 'continuation_routed', 'fresh_rerun_routed')`,
      ),
    /** The same invariant for an action-owned FINAL checkpoint queue. */
    activeVerifyOwnerUq: uniqueIndex("ri_recovery_active_verify_owner_uq")
      .on(t.targetVerifyQueueId)
      .where(
        sql`${t.targetVerifyQueueId} IS NOT NULL AND ${t.state} = 'continuation_routed'`,
      ),
    inputEvidenceSignatureCheck: check(
      "result_interpretation_recovery_actions_signature_check",
      sql`${t.inputEvidenceSignature} ~ '^[0-9a-f]{64}$'`,
    ),
    fidelityCheck: check(
      "result_interpretation_recovery_actions_fidelity_check",
      sql`${t.fidelity} IN ('urans_precalc', 'urans_full')`,
    ),
    actionCheck: check(
      "result_interpretation_recovery_actions_action_check",
      sql`${t.requestedAction} IN ('continue_exact_case', 'verify_restart_proof_then_rerun')`,
    ),
    correctiveTailPeriodsCheck: check(
      "ri_recovery_tail_periods_ck",
      sql`${t.correctiveTailPeriods} IS NULL OR ${t.correctiveTailPeriods} BETWEEN 1 AND 3`,
    ),
    stateCheck: check(
      "result_interpretation_recovery_actions_state_check",
      sql`${t.state} IN ('pending', 'routing', 'waiting_for_precalc', 'continuation_routed', 'fresh_rerun_routed', 'satisfied', 'blocked', 'cancelled')`,
    ),
    attemptCountCheck: check(
      "result_interpretation_recovery_actions_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    leaseShapeCheck: check(
      "result_interpretation_recovery_actions_lease_shape_check",
      sql`(
        ${t.state} = 'routing'
        AND ${t.claimToken} IS NOT NULL
        AND ${t.claimExpiresAt} IS NOT NULL
      ) OR (
        ${t.state} <> 'routing'
        AND ${t.claimToken} IS NULL
        AND ${t.claimExpiresAt} IS NULL
      )`,
    ),
    targetShapeCheck: check(
      "result_interpretation_recovery_actions_target_shape_check",
      sql`NOT (
        ${t.targetUransRequestId} IS NOT NULL
        AND ${t.targetVerifyQueueId} IS NOT NULL
      )`,
    ),
    routedTargetCheck: check(
      "result_interpretation_recovery_actions_routed_target_check",
      sql`(
        ${t.state} NOT IN (
          'waiting_for_precalc',
          'continuation_routed',
          'fresh_rerun_routed'
        )
      ) OR (
        ${t.state} IN ('waiting_for_precalc', 'fresh_rerun_routed')
        AND ${t.targetUransRequestId} IS NOT NULL
        AND ${t.targetVerifyQueueId} IS NULL
      ) OR (
        ${t.state} = 'continuation_routed'
        AND (
          (${t.targetUransRequestId} IS NOT NULL AND ${t.targetVerifyQueueId} IS NULL)
          OR (${t.targetUransRequestId} IS NULL AND ${t.targetVerifyQueueId} IS NOT NULL)
        )
      )`,
    ),
  }),
);

/**
 * Durable recovery receipt for a legacy FAST-URANS attempt whose source has
 * no current, verified GCS archive.  It is deliberately separate from
 * `resultInterpretationRecoveryActions`: that archive-backed ledger can prove
 * an exact continuation, whereas this one can only request a bounded *fresh*
 * PRECALC generation.  The original attempt remains immutable historical
 * evidence and this row is only a scheduler ownership record.
 */
export const legacyUransArchiveGapRecoveryActions = pgTable(
  "legacy_urans_archive_gap_recovery_actions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    /** Fixed evidence predicate; never claim that a local/partial archive is
     * a restart source. */
    sourceCondition: text("source_condition")
      .notNull()
      .default("missing_current_verified_gcs_archive"),
    /** This ledger is FAST-only. FULL remains the ordinary verify stage after
     * a newly accepted FAST generation. */
    fidelity: text("fidelity").notNull().default("urans_precalc"),
    // pending | routing | fresh_rerun_routed | satisfied | blocked | cancelled
    state: text("state").notNull().default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    claimToken: uuid("claim_token"),
    claimExpiresAt: ts(),
    nextAttemptAt: ts().notNull().defaultNow(),
    /** Immutable ownership receipt for the normal PRECALC request. */
    targetUransRequestId: uuid("target_urans_request_id").references(
      (): AnyPgColumn => simUransRequests.id,
      { onDelete: "restrict" },
    ),
    decisionReason: text("decision_reason"),
    lastError: text("last_error"),
    createdBy: text("created_by")
      .notNull()
      .default("legacy-archive-gap-planner"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "legacy_urans_archive_gap_recovery_attempt_owner_fk",
    }).onDelete("cascade"),
    sourceAttemptUq: uniqueIndex(
      "legacy_urans_archive_gap_recovery_source_uq",
    ).on(t.resultAttemptId),
    readyIdx: index("legacy_urans_archive_gap_recovery_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    leaseIdx: index("legacy_urans_archive_gap_recovery_lease_idx").on(
      t.state,
      t.claimExpiresAt,
    ),
    requestIdx: index("legacy_urans_archive_gap_recovery_request_idx").on(
      t.targetUransRequestId,
    ),
    activeRequestOwnerUq: uniqueIndex(
      "legacy_urans_archive_gap_recovery_active_request_uq",
    )
      .on(t.targetUransRequestId)
      .where(
        sql`${t.targetUransRequestId} IS NOT NULL AND ${t.state} = 'fresh_rerun_routed'`,
      ),
    sourceConditionCheck: check(
      "legacy_urans_archive_gap_recovery_source_condition_check",
      sql`${t.sourceCondition} = 'missing_current_verified_gcs_archive'`,
    ),
    fidelityCheck: check(
      "legacy_urans_archive_gap_recovery_fidelity_check",
      sql`${t.fidelity} = 'urans_precalc'`,
    ),
    stateCheck: check(
      "legacy_urans_archive_gap_recovery_state_check",
      sql`${t.state} IN ('pending', 'routing', 'fresh_rerun_routed', 'satisfied', 'blocked', 'cancelled')`,
    ),
    attemptCountCheck: check(
      "legacy_urans_archive_gap_recovery_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    leaseShapeCheck: check(
      "legacy_urans_archive_gap_recovery_lease_shape_check",
      sql`(
        ${t.state} = 'routing'
        AND ${t.claimToken} IS NOT NULL
        AND ${t.claimExpiresAt} IS NOT NULL
      ) OR (
        ${t.state} <> 'routing'
        AND ${t.claimToken} IS NULL
        AND ${t.claimExpiresAt} IS NULL
      )`,
    ),
    routedTargetCheck: check(
      "legacy_urans_archive_gap_recovery_routed_target_check",
      sql`${t.state} <> 'fresh_rerun_routed' OR ${t.targetUransRequestId} IS NOT NULL`,
    ),
    createdByCheck: check(
      "legacy_urans_archive_gap_recovery_created_by_check",
      sql`btrim(${t.createdBy}) <> ''`,
    ),
  }),
);

/**
 * Append-only choice of which immutable interpretation projects into a
 * result.  Rollback means adding a later selection, never editing a prior
 * scientific claim or selection record.
 */
export const resultCanonicalSelections = pgTable(
  "result_canonical_selections",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    resultInterpretationId: uuid("result_interpretation_id").notNull(),
    backfillRunId: uuid("backfill_run_id").references(
      () => resultInterpretationBackfillRuns.id,
      { onDelete: "restrict" },
    ),
    selectionNamespace: text("selection_namespace").notNull(),
    reason: text("reason").notNull(),
    actor: text("actor").notNull().default("system"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_canonical_selections_attempt_owner_fk",
    }).onDelete("cascade"),
    interpretationOwnerFk: foreignKey({
      columns: [t.resultInterpretationId, t.resultAttemptId, t.resultId],
      foreignColumns: [
        resultInterpretations.id,
        resultInterpretations.resultAttemptId,
        resultInterpretations.resultId,
      ],
      name: "result_canonical_selections_interpretation_owner_fk",
    }).onDelete("restrict"),
    idResultUq: unique("result_canonical_selections_id_result_uq").on(
      t.id,
      t.resultId,
    ),
    resultCreatedIdx: index(
      "result_canonical_selections_result_created_idx",
    ).on(t.resultId, t.createdAt),
    namespaceIdx: index("result_canonical_selections_namespace_idx").on(
      t.selectionNamespace,
      t.createdAt,
    ),
    textShapeCheck: check(
      "result_canonical_selections_text_shape_check",
      sql`btrim(${t.selectionNamespace}) <> '' AND btrim(${t.reason}) <> '' AND btrim(${t.actor}) <> ''`,
    ),
  }),
);

/**
 * Immutable quarantine for a genuine solver archive whose exact engine
 * job/case has no result or result-attempt owner.  This is preservation and
 * operator discovery only: it deliberately carries no coefficients, AoA, or
 * polar/result ownership.  The exact manifest member set is retained as JSON
 * because no logical result-artifact rows existed when the worker died.
 */
export const solverEvidenceOrphanQuarantines = pgTable(
  "solver_evidence_orphan_quarantines",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    simJobId: uuid("sim_job_id")
      .notNull()
      .references((): AnyPgColumn => simJobs.id),
    engineJobId: text("engine_job_id").notNull(),
    engineCaseSlug: text("engine_case_slug").notNull(),
    evidencePath: text("evidence_path").notNull(),
    quarantineReason: text("quarantine_reason")
      .notNull()
      .default("terminal_engine_evidence_not_ingested"),
    sourceArtifactId: uuid("source_artifact_id")
      .notNull()
      .references(() => solverEvidenceArtifacts.id),
    blobId: uuid("blob_id")
      .notNull()
      .references(() => solverEvidenceBlobs.id),
    manifestSha256: text("manifest_sha256").notNull(),
    manifestByteSize: bigint("manifest_byte_size", {
      mode: "number",
    }).notNull(),
    archiveMemberSetSha256: text("archive_member_set_sha256").notNull(),
    archiveMemberCount: integer("archive_member_count").notNull(),
    archiveMembers: jsonb("archive_members")
      .$type<Array<{ path: string; sha256: string; byteSize: number }>>()
      .notNull(),
    sourceArchives: jsonb("source_archives")
      .$type<
        Array<{
          path: string;
          compression: "gzip" | "zstd";
          sha256: string;
          byteSize: number;
          uncompressedTarSha256?: string;
          uncompressedTarByteSize?: number;
        }>
      >()
      .notNull(),
    migrationReceiptSha256: text("migration_receipt_sha256").notNull(),
    migrationReceiptByteSize: bigint("migration_receipt_byte_size", {
      mode: "number",
    }).notNull(),
    verificationMode: text("verification_mode").notNull(),
    remoteVerifiedAt: ts().notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    jobEvidenceUq: unique(
      "solver_evidence_orphan_quarantines_job_evidence_uq",
    ).on(t.engineJobId, t.evidencePath),
    sourceArtifactUq: unique(
      "solver_evidence_orphan_quarantines_source_artifact_uq",
    ).on(t.sourceArtifactId),
    simJobIdx: index("solver_evidence_orphan_quarantines_sim_job_idx").on(
      t.simJobId,
    ),
    blobIdx: index("solver_evidence_orphan_quarantines_blob_idx").on(t.blobId),
    createdIdx: index("solver_evidence_orphan_quarantines_created_idx").on(
      t.createdAt,
    ),
    jobIdCheck: check(
      "solver_evidence_orphan_quarantines_job_id_check",
      sql`btrim(${t.engineJobId}) <> '' AND ${t.engineJobId} !~ '[/\\\\]'`,
    ),
    caseSlugCheck: check(
      "solver_evidence_orphan_quarantines_case_slug_check",
      sql`btrim(${t.engineCaseSlug}) <> '' AND ${t.engineCaseSlug} !~ '[/\\\\]' AND ${t.engineCaseSlug} NOT IN ('.', '..')`,
    ),
    evidencePathCheck: check(
      "solver_evidence_orphan_quarantines_evidence_path_check",
      sql`btrim(${t.evidencePath}) <> '' AND ${t.evidencePath} NOT LIKE '/%' AND ${t.evidencePath} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.evidencePath}) = 0`,
    ),
    reasonCheck: check(
      "solver_evidence_orphan_quarantines_reason_check",
      sql`${t.quarantineReason} = 'terminal_engine_evidence_not_ingested'`,
    ),
    manifestShaCheck: check(
      "solver_evidence_orphan_quarantines_manifest_sha_check",
      sql`${t.manifestSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    manifestSizeCheck: check(
      "solver_evidence_orphan_quarantines_manifest_size_check",
      sql`${t.manifestByteSize} > 0`,
    ),
    memberSetShaCheck: check(
      "solver_evidence_orphan_quarantines_member_set_sha_check",
      sql`${t.archiveMemberSetSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    memberCountCheck: check(
      "solver_evidence_orphan_quarantines_member_count_check",
      sql`${t.archiveMemberCount} > 0`,
    ),
    archiveMembersCheck: check(
      "solver_evidence_orphan_quarantines_archive_members_check",
      sql`jsonb_typeof(${t.archiveMembers}) = 'array'`,
    ),
    sourceArchivesCheck: check(
      "solver_evidence_orphan_quarantines_source_archives_check",
      sql`jsonb_typeof(${t.sourceArchives}) = 'array' AND jsonb_array_length(${t.sourceArchives}) > 0`,
    ),
    receiptShaCheck: check(
      "solver_evidence_orphan_quarantines_receipt_sha_check",
      sql`${t.migrationReceiptSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    receiptSizeCheck: check(
      "solver_evidence_orphan_quarantines_receipt_size_check",
      sql`${t.migrationReceiptByteSize} > 0`,
    ),
  }),
);

/**
 * Immutable preservation record for a terminal solver evidence directory whose
 * original package is incomplete and therefore cannot be registered as a
 * canonical engine bundle.  The forensic package is intentionally linked only
 * to its physical GCS blob: it owns no result, result attempt, AoA, evidence
 * artifact, or solver-evidence archive.
 */
export const solverEvidenceIncompleteQuarantines = pgTable(
  "solver_evidence_incomplete_quarantines",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    simJobId: uuid("sim_job_id")
      .notNull()
      .references((): AnyPgColumn => simJobs.id),
    engineJobId: text("engine_job_id").notNull(),
    engineCaseSlug: text("engine_case_slug").notNull(),
    evidencePath: text("evidence_path").notNull(),
    quarantineReason: text("quarantine_reason")
      .notNull()
      .default("terminal_uningested_incomplete_archive"),
    blobId: uuid("blob_id")
      .notNull()
      .references(() => solverEvidenceBlobs.id),
    originalManifestSha256: text("original_manifest_sha256").notNull(),
    originalManifestByteSize: bigint("original_manifest_byte_size", {
      mode: "number",
    }).notNull(),
    expectedMemberSetSha256: text("expected_member_set_sha256").notNull(),
    expectedMemberCount: integer("expected_member_count").notNull(),
    retainedMemberSetSha256: text("retained_member_set_sha256").notNull(),
    retainedMemberCount: integer("retained_member_count").notNull(),
    missingMemberSetSha256: text("missing_member_set_sha256").notNull(),
    missingMemberCount: integer("missing_member_count").notNull(),
    expectedMembers: jsonb("expected_members")
      .$type<Array<{ path: string; sha256: string; byteSize: number }>>()
      .notNull(),
    retainedMembers: jsonb("retained_members")
      .$type<
        Array<{
          path: string;
          sha256: string;
          byteSize: number;
          packagePath: string;
          sources: Array<
            | { kind: "local_raw"; sourcePath: string }
            | {
                kind: "corrupt_archive_member" | "sibling_archive_member";
                sourceArchiveSha256: string;
                memberPath: string;
              }
          >;
        }>
      >()
      .notNull(),
    missingMembers: jsonb("missing_members")
      .$type<Array<{ path: string; sha256: string; byteSize: number }>>()
      .notNull(),
    sourceArchives: jsonb("source_archives")
      .$type<
        Array<{
          role: "corrupt_original" | "recovery_sibling";
          jobId: string;
          evidencePath: string;
          path: string;
          compression: "gzip" | "zstd";
          sha256: string;
          byteSize: number;
          integrity: "truncated" | "verified_complete";
          packagePath?: string;
          readableTarByteSize?: number;
          terminalError?: string;
          uncompressedTarSha256?: string;
          uncompressedTarByteSize?: number;
        }>
      >()
      .notNull(),
    packageManifestSha256: text("package_manifest_sha256").notNull(),
    packageManifestByteSize: bigint("package_manifest_byte_size", {
      mode: "number",
    }).notNull(),
    packageMemberSetSha256: text("package_member_set_sha256").notNull(),
    packageMemberCount: integer("package_member_count").notNull(),
    packageMembers: jsonb("package_members")
      .$type<Array<{ path: string; sha256: string; byteSize: number }>>()
      .notNull(),
    migrationReceiptSha256: text("migration_receipt_sha256").notNull(),
    migrationReceiptByteSize: bigint("migration_receipt_byte_size", {
      mode: "number",
    }).notNull(),
    verificationMode: text("verification_mode").notNull(),
    remoteVerifiedAt: ts().notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    jobEvidenceUq: unique(
      "solver_evidence_incomplete_quarantines_job_evidence_uq",
    ).on(t.engineJobId, t.evidencePath),
    blobUq: unique("solver_evidence_incomplete_quarantines_blob_uq").on(
      t.blobId,
    ),
    simJobIdx: index("solver_evidence_incomplete_quarantines_sim_job_idx").on(
      t.simJobId,
    ),
    createdIdx: index("solver_evidence_incomplete_quarantines_created_idx").on(
      t.createdAt,
    ),
    jobIdCheck: check(
      "solver_evidence_incomplete_quarantines_job_id_check",
      sql`btrim(${t.engineJobId}) <> '' AND ${t.engineJobId} !~ '[/\\\\]'`,
    ),
    caseSlugCheck: check(
      "solver_evidence_incomplete_quarantines_case_slug_check",
      sql`btrim(${t.engineCaseSlug}) <> '' AND ${t.engineCaseSlug} !~ '[/\\\\]' AND ${t.engineCaseSlug} NOT IN ('.', '..')`,
    ),
    evidencePathCheck: check(
      "solver_evidence_incomplete_quarantines_evidence_path_check",
      sql`btrim(${t.evidencePath}) <> '' AND ${t.evidencePath} NOT LIKE '/%' AND ${t.evidencePath} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.evidencePath}) = 0`,
    ),
    reasonCheck: check(
      "solver_evidence_incomplete_quarantines_reason_check",
      sql`${t.quarantineReason} = 'terminal_uningested_incomplete_archive'`,
    ),
    identityChecks: check(
      "solver_evidence_incomplete_quarantines_identity_checks",
      sql`${t.originalManifestSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.originalManifestByteSize} > 0
        AND ${t.expectedMemberSetSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.retainedMemberSetSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.missingMemberSetSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.packageManifestSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.packageManifestByteSize} > 0
        AND ${t.packageMemberSetSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.migrationReceiptSha256} ~ '^[0-9a-f]{64}$'
        AND ${t.migrationReceiptByteSize} > 0`,
    ),
    countChecks: check(
      "solver_evidence_incomplete_quarantines_count_checks",
      sql`${t.expectedMemberCount} > 0
        AND ${t.retainedMemberCount} >= 0
        AND ${t.missingMemberCount} >= 0
        AND ${t.expectedMemberCount} = ${t.retainedMemberCount} + ${t.missingMemberCount}
        AND ${t.packageMemberCount} > 0`,
    ),
    jsonChecks: check(
      "solver_evidence_incomplete_quarantines_json_checks",
      sql`jsonb_typeof(${t.expectedMembers}) = 'array'
        AND jsonb_typeof(${t.retainedMembers}) = 'array'
        AND jsonb_typeof(${t.missingMembers}) = 'array'
        AND jsonb_typeof(${t.sourceArchives}) = 'array'
        AND jsonb_array_length(${t.sourceArchives}) > 0
        AND jsonb_typeof(${t.packageMembers}) = 'array'`,
    ),
  }),
);

/**
 * Permanent, immutable fence for one exact GCS generation that is proven by
 * an OpenCFD 2606 canary attestation and has no solver-evidence owner.  It is
 * deliberately not a solverEvidenceBlob: canary bytes are operational proof,
 * not campaign/result evidence.
 */
export const solverCanaryObjectCleanupReservations = pgTable(
  "solver_canary_object_cleanup_reservations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    canaryAttestationId: uuid("canary_attestation_id")
      .notNull()
      .references(() => solverEngineCanaryAttestations.id),
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    /** GCS uint64 generation, stored as decimal text to avoid JS rounding. */
    generation: text("generation").notNull(),
    sha256: text("sha256").notNull(),
    byteSize: bigint("byte_size", { mode: "number" }).notNull(),
    crc32c: text("crc32c").notNull(),
    reservedBy: text("reserved_by").notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    targetUq: unique("solver_canary_cleanup_target_uq").on(
      t.bucket,
      t.objectKey,
      t.generation,
    ),
    attestationIdx: index("solver_canary_cleanup_attestation_idx").on(
      t.canaryAttestationId,
      t.createdAt,
    ),
    bucketCheck: check(
      "solver_canary_cleanup_bucket_check",
      sql`btrim(${t.bucket}) <> ''`,
    ),
    objectKeyCheck: check(
      "solver_canary_cleanup_object_key_check",
      sql`btrim(${t.objectKey}) <> '' AND ${t.objectKey} NOT LIKE '/%' AND ${t.objectKey} !~ '(^|/)[.]{1,2}(/|$)' AND position(E'\\\\' in ${t.objectKey}) = 0`,
    ),
    generationCheck: check(
      "solver_canary_cleanup_generation_check",
      sql`${t.generation} ~ '^[1-9][0-9]{0,19}$'`,
    ),
    sha256Check: check(
      "solver_canary_cleanup_sha256_check",
      sql`${t.sha256} ~ '^[0-9a-f]{64}$'`,
    ),
    byteSizeCheck: check(
      "solver_canary_cleanup_byte_size_check",
      sql`${t.byteSize} > 0`,
    ),
    crc32cCheck: check(
      "solver_canary_cleanup_crc32c_check",
      sql`${t.crc32c} ~ '^[A-Za-z0-9+/]{6}==$'`,
    ),
    actorCheck: check(
      "solver_canary_cleanup_actor_check",
      sql`btrim(${t.reservedBy}) <> ''`,
    ),
  }),
);

/** Append-only acknowledgement of an exact generation-matched GCS delete. */
export const solverCanaryObjectCleanupReceipts = pgTable(
  "solver_canary_object_cleanup_receipts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    cleanupReservationId: uuid("cleanup_reservation_id")
      .notNull()
      .unique()
      .references(() => solverCanaryObjectCleanupReservations.id),
    outcome: text("outcome")
      .$type<"deleted" | "already_absent_after_reservation">()
      .notNull(),
    receiptSha256: text("receipt_sha256").notNull().unique(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    executedBy: text("executed_by").notNull(),
    deletedAt: timestamp("deleted_at", { withTimezone: true }).notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    outcomeCheck: check(
      "solver_canary_cleanup_receipt_outcome_check",
      sql`${t.outcome} IN ('deleted', 'already_absent_after_reservation')`,
    ),
    sha256Check: check(
      "solver_canary_cleanup_receipt_sha256_check",
      sql`${t.receiptSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    jsonCheck: check(
      "solver_canary_cleanup_receipt_json_check",
      sql`jsonb_typeof(${t.receipt}) = 'object'`,
    ),
    actorCheck: check(
      "solver_canary_cleanup_receipt_actor_check",
      sql`btrim(${t.executedBy}) <> ''`,
    ),
  }),
);

/**
 * Immutable ownership for OpenCFD 2606 cutover-canary archives that have no
 * aerodynamic result owner. These rows preserve operational proof only: they
 * intentionally carry no result, attempt, AoA, or coefficient identity.
 */
export const solverOperationalCanaryApprovedInventory = pgTable(
  "solver_operational_canary_approved_inventory",
  {
    inventorySha256: text("inventory_sha256").notNull(),
    engineJobId: text("engine_job_id").notNull(),
    evidencePath: text("evidence_path").notNull(),
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    generation: text("generation").notNull(),
    rowSealSha256: text("row_seal_sha256").notNull(),
  },
  (t) => ({
    pk: primaryKey({
      columns: [t.engineJobId, t.evidencePath],
      name: "solver_operational_canary_approved_inventory_pk",
    }),
    targetUq: unique("solver_operational_canary_approved_target_uq").on(
      t.bucket,
      t.objectKey,
      t.generation,
    ),
  }),
);

export const solverOperationalCanaryEvidenceObjects = pgTable(
  "solver_operational_canary_evidence_objects",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    approvedInventorySha256: text("approved_inventory_sha256").notNull(),
    provenanceKind: text("provenance_kind")
      .$type<"attested_canary" | "unattested_cutover_canary">()
      .notNull(),
    canaryAttestationId: uuid("canary_attestation_id").references(
      () => solverEngineCanaryAttestations.id,
    ),
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    solverRuntimeBuildId: uuid("solver_runtime_build_id")
      .notNull()
      .references(() => solverRuntimeBuilds.id),
    engineJobId: text("engine_job_id").notNull(),
    evidencePath: text("evidence_path").notNull(),
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    /** GCS uint64 generation, stored as decimal text to avoid JS rounding. */
    generation: text("generation").notNull(),
    storedSha256: text("stored_sha256").notNull(),
    storedByteSize: bigint("stored_byte_size", { mode: "number" }).notNull(),
    crc32c: text("crc32c").notNull(),
    tarSha256: text("tar_sha256").notNull(),
    tarByteSize: bigint("tar_byte_size", { mode: "number" }).notNull(),
    zstdLevel: integer("zstd_level").notNull(),
    pointerSha256: text("pointer_sha256").notNull(),
    pointerByteSize: bigint("pointer_byte_size", { mode: "number" }).notNull(),
    manifestSha256: text("manifest_sha256").notNull(),
    manifestByteSize: bigint("manifest_byte_size", {
      mode: "number",
    }).notNull(),
    archiveMemberSetSha256: text("archive_member_set_sha256").notNull(),
    archiveMemberCount: integer("archive_member_count").notNull(),
    statusSha256: text("status_sha256").notNull(),
    statusByteSize: bigint("status_byte_size", { mode: "number" }).notNull(),
    sourceBuildSha256: text("source_build_sha256"),
    sourceBuildByteSize: bigint("source_build_byte_size", { mode: "number" }),
    sourceJournalSha256: text("source_journal_sha256"),
    sourceJournalByteSize: bigint("source_journal_byte_size", {
      mode: "number",
    }),
    operatorReceiptSha256: text("operator_receipt_sha256"),
    operatorReceiptByteSize: bigint("operator_receipt_byte_size", {
      mode: "number",
    }),
    cutoverFailurePhase: text("cutover_failure_phase"),
    cutoverFailureExitCode: integer("cutover_failure_exit_code"),
    registrationReceiptSha256: text("registration_receipt_sha256")
      .notNull()
      .unique(),
    registrationReceiptCanonical: text(
      "registration_receipt_canonical",
    ).notNull(),
    registrationReceipt: jsonb("registration_receipt")
      .$type<Record<string, unknown>>()
      .notNull(),
    registeredBy: text("registered_by").notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    targetUq: unique("solver_operational_canary_evidence_target_uq").on(
      t.bucket,
      t.objectKey,
      t.generation,
    ),
    jobPathUq: unique("solver_operational_canary_evidence_job_path_uq").on(
      t.engineJobId,
      t.evidencePath,
    ),
    approvedMemberFk: foreignKey({
      columns: [t.engineJobId, t.evidencePath],
      foreignColumns: [
        solverOperationalCanaryApprovedInventory.engineJobId,
        solverOperationalCanaryApprovedInventory.evidencePath,
      ],
      name: "solver_operational_canary_evidence_approved_member_fk",
    }),
    runtimeBuildOwnerFk: foreignKey({
      columns: [t.solverRuntimeBuildId, t.solverImplementationId],
      foreignColumns: [
        solverRuntimeBuilds.id,
        solverRuntimeBuilds.solverImplementationId,
      ],
      name: "solver_operational_canary_evidence_runtime_owner_fk",
    }),
    jobIdx: index("solver_operational_canary_evidence_job_idx").on(
      t.engineJobId,
      t.createdAt,
    ),
    runtimeIdx: index("solver_operational_canary_evidence_runtime_idx").on(
      t.solverRuntimeBuildId,
      t.createdAt,
    ),
  }),
);

/** Append-only proof that local canary bytes were stripped only after a fresh
 * generation-pinned restore of the archive, manifest, and every member. The
 * exact GCS generation remains retained. */
export const solverOperationalCanaryRetentionReceipts = pgTable(
  "solver_operational_canary_retention_receipts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    canaryEvidenceObjectId: uuid("canary_evidence_object_id")
      .notNull()
      .unique()
      .references(() => solverOperationalCanaryEvidenceObjects.id),
    outcome: text("outcome")
      .$type<"local_evidence_stripped" | "already_remote_only">()
      .notNull(),
    verificationMode: text("verification_mode").notNull(),
    verifiedMemberCount: integer("verified_member_count").notNull(),
    bytesDeleted: bigint("bytes_deleted", { mode: "number" }).notNull(),
    receiptSha256: text("receipt_sha256").notNull().unique(),
    receiptCanonical: text("receipt_canonical").notNull(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    executedBy: text("executed_by").notNull(),
    verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
);

export const fieldRenderCache = pgTable(
  "field_render_cache",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    field: text("field").notNull(),
    role: text("role").notNull().default("instantaneous"),
    paramsHash: text("params_hash").notNull(),
    params: jsonb("params").$type<Record<string, unknown>>().notNull(),
    kind: mediaKindEnum("kind").notNull().default("image"),
    storageKey: text("storage_key").notNull(),
    mimeType: text("mime_type").notNull(),
    sha256: text("sha256").notNull(),
    byteSize: bigint("byte_size", { mode: "number" }).notNull(),
    width: integer("width"),
    height: integer("height"),
    frameCount: integer("frame_count"),
    durationS: doublePrecision("duration_s"),
    engineUrl: text("engine_url"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    resultIdx: index("field_render_cache_result_idx").on(t.resultId),
    renderUq: uniqueIndex("field_render_cache_result_params_uq").on(
      t.resultId,
      t.field,
      t.role,
      t.paramsHash,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 9. Force history — URANS Cl(t)/Cd(t) as columnar jsonb (1:1 with a result).
// ---------------------------------------------------------------------------
export const forceHistory = pgTable(
  "force_history",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id"),
    // 0204: all four arrays are NULL together only after exact GCS restore.
    // The reverse composite (history_archive_id,id) FK is migration-owned to
    // avoid a recursive Drizzle inference cycle with solverHistoryArchives.
    historyArchiveId: uuid("history_archive_id").references(
      (): AnyPgColumn => solverHistoryArchives.id,
    ),
    t: jsonb("t").$type<number[]>(),
    cl: jsonb("cl").$type<number[]>(),
    cd: jsonb("cd").$type<number[]>(),
    cm: jsonb("cm").$type<number[]>(),
    clMean: doublePrecision("cl_mean"),
    clRms: doublePrecision("cl_rms"),
    cdMean: doublePrecision("cd_mean"),
    cdRms: doublePrecision("cd_rms"),
    strouhal: doublePrecision("strouhal"),
    sheddingFreqHz: doublePrecision("shedding_freq_hz"),
    sampleCount: integer("sample_count"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "force_history_attempt_owner_fk",
    }).onDelete("cascade"),
    resultIdx: index("force_history_result_idx").on(t.resultId),
    attemptUq: uniqueIndex("force_history_attempt_uq")
      .on(t.resultAttemptId)
      .where(sql`${t.resultAttemptId} IS NOT NULL`),
    legacyResultUq: uniqueIndex("force_history_legacy_result_uq")
      .on(t.resultId)
      .where(sql`${t.resultAttemptId} IS NULL`),
    inlineBackfillIdx: index("force_history_inline_backfill_idx").on(t.id)
      .where(sql`${t.historyArchiveId} IS NULL`),
    storageShapeCheck: check("force_history_storage_shape", sql`
      (${t.t} IS NOT NULL AND ${t.cl} IS NOT NULL AND ${t.cd} IS NOT NULL AND ${t.historyArchiveId} IS NULL)
      OR (${t.t} IS NULL AND ${t.cl} IS NULL AND ${t.cd} IS NULL AND ${t.cm} IS NULL AND ${t.historyArchiveId} IS NOT NULL)
    `),
  }),
);

// Immutable physical force-history array objects, independent of report
// archives. Scalar history metadata and all attempt payloads remain inline.
export const solverHistoryArchives = pgTable("solver_history_archives", {
  id: uuid("id").primaryKey().defaultRandom(),
  sourceInstance: text("source_instance").notNull(),
  sourceKind: text("source_kind").notNull().$type<"force_history">(),
  sourceId: uuid("source_id").notNull().references((): AnyPgColumn => forceHistory.id, { onDelete: "cascade" }),
  resultId: uuid("result_id").notNull().references((): AnyPgColumn => results.id, { onDelete: "cascade" }),
  resultAttemptId: uuid("result_attempt_id").references((): AnyPgColumn => resultAttempts.id, { onDelete: "cascade" }),
  sourceSha256: text("source_sha256").notNull(),
  sourceByteSize: bigint("source_byte_size", { mode: "number" }).notNull(),
  envelopeSha256: text("envelope_sha256").notNull(),
  envelopeByteSize: bigint("envelope_byte_size", { mode: "number" }).notNull(),
  storedSha256: text("stored_sha256").notNull(),
  storedByteSize: bigint("stored_byte_size", { mode: "number" }).notNull(),
  bucket: text("bucket").notNull(),
  objectKey: text("object_key").notNull(),
  generation: text("generation").notNull(),
  crc32c: text("crc32c").notNull(),
  verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull().defaultNow(),
}, (t) => ({
  sourceUq: unique("solver_history_archives_source_uq").on(t.sourceInstance, t.sourceKind, t.sourceId, t.sourceSha256),
  objectUq: unique("solver_history_archives_object_uq").on(t.bucket, t.objectKey, t.generation),
  ownerUq: unique("solver_history_archives_owner_uq").on(t.id, t.sourceId),
  resultIdx: index("solver_history_archives_result_idx").on(t.resultId, t.resultAttemptId),
  attemptOwnerFk: foreignKey({ columns: [t.resultAttemptId, t.resultId], foreignColumns: [resultAttempts.id, resultAttempts.resultId],
    name: "solver_history_archives_attempt_owner_fk" }).onDelete("cascade"),
  sourceKindCheck: check("solver_history_archives_source_kind_check", sql`${t.sourceKind} = 'force_history'`),
  sourceInstanceCheck: check("solver_history_archives_source_instance_check", sql`${t.sourceInstance} ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'`),
  sourceShaCheck: check("solver_history_archives_source_sha256_check", sql`${t.sourceSha256} ~ '^[a-f0-9]{64}$'`),
  sourceSizeCheck: check("solver_history_archives_source_byte_size_check", sql`${t.sourceByteSize} BETWEEN 1 AND 33554432`),
  envelopeShaCheck: check("solver_history_archives_envelope_sha256_check", sql`${t.envelopeSha256} ~ '^[a-f0-9]{64}$'`),
  envelopeSizeCheck: check("solver_history_archives_envelope_byte_size_check", sql`${t.envelopeByteSize} BETWEEN 1 AND 67112960`),
  storedShaCheck: check("solver_history_archives_stored_sha256_check", sql`${t.storedSha256} ~ '^[a-f0-9]{64}$'`),
  storedSizeCheck: check("solver_history_archives_stored_byte_size_check", sql`${t.storedByteSize} BETWEEN 1 AND 67178496`),
  bucketCheck: check("solver_history_archives_bucket_check", sql`btrim(${t.bucket}) <> '' AND position('/' in ${t.bucket}) = 0`),
  objectKeyCheck: check("solver_history_archives_object_key_check", sql`btrim(${t.objectKey}) <> '' AND ${t.objectKey} !~ '^/|(^|/)[.]{1,2}(/|$)|//'`),
  generationCheck: check("solver_history_archives_generation_check", sql`${t.generation} ~ '^[1-9][0-9]{0,19}$'`),
  crc32cCheck: check("solver_history_archives_crc32c_check", sql`${t.crc32c} ~ '^[A-Za-z0-9+/]{6}==$'`),
}));

/** Canonical history representation only. Force history and attempt payloads
 * retain their separate owners and storage contracts. */
export const resultHistoryArchives = pgTable("result_history_archives", {
  id: uuid("id").primaryKey().defaultRandom(),
  sourceInstance: text("source_instance").notNull(),
  sourceKind: text("source_kind").notNull().$type<"steady_history" | "frame_track">(),
  resultId: uuid("result_id").notNull().references((): AnyPgColumn => results.id, { onDelete: "cascade" }),
  resultAttemptId: uuid("result_attempt_id"),
  sourceSha256: text("source_sha256").notNull(),
  valueSha256: text("value_sha256").notNull(),
  sourceByteSize: bigint("source_byte_size", { mode: "number" }).notNull(),
  inlineMetadata: jsonb("inline_metadata").notNull(),
  envelopeSha256: text("envelope_sha256").notNull(),
  envelopeByteSize: bigint("envelope_byte_size", { mode: "number" }).notNull(),
  storedSha256: text("stored_sha256").notNull(),
  storedByteSize: bigint("stored_byte_size", { mode: "number" }).notNull(),
  bucket: text("bucket").notNull(),
  objectKey: text("object_key").notNull(),
  generation: text("generation").notNull(),
  crc32c: text("crc32c").notNull(),
  verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull(),
}, (t) => ({
  sourceUq: uniqueIndex("result_history_archives_source_uq").on(
    t.sourceInstance, t.sourceKind, t.resultId, sql`coalesce(${t.resultAttemptId}::text, 'legacy')`, t.sourceSha256,
  ),
  objectUq: unique("result_history_archives_object_uq").on(t.bucket, t.objectKey, t.generation),
  ownerUq: unique("result_history_archives_owner_uq").on(t.id, t.resultId),
  attemptOwnerFk: foreignKey({ columns: [t.resultAttemptId, t.resultId],
    foreignColumns: [resultAttempts.id, resultAttempts.resultId],
    name: "result_history_archives_attempt_owner_fk" }).onDelete("cascade"),
  sourceKindCheck: check("result_history_archives_source_kind_check", sql`${t.sourceKind} IN ('steady_history', 'frame_track')`),
  sourceInstanceCheck: check("result_history_archives_source_instance_check", sql`${t.sourceInstance} ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'`),
  sourceShaCheck: check("result_history_archives_source_sha256_check", sql`${t.sourceSha256} ~ '^[a-f0-9]{64}$'`),
  valueShaCheck: check("result_history_archives_value_sha256_check", sql`${t.valueSha256} ~ '^[a-f0-9]{64}$'`),
  sourceSizeCheck: check("result_history_archives_source_byte_size_check", sql`${t.sourceByteSize} BETWEEN 1 AND 33554432`),
  envelopeShaCheck: check("result_history_archives_envelope_sha256_check", sql`${t.envelopeSha256} ~ '^[a-f0-9]{64}$'`),
  envelopeSizeCheck: check("result_history_archives_envelope_byte_size_check", sql`${t.envelopeByteSize} BETWEEN 1 AND 67112960`),
  storedShaCheck: check("result_history_archives_stored_sha256_check", sql`${t.storedSha256} ~ '^[a-f0-9]{64}$'`),
  storedSizeCheck: check("result_history_archives_stored_byte_size_check", sql`${t.storedByteSize} BETWEEN 1 AND 67178496`),
  bucketCheck: check("result_history_archives_bucket_check", sql`btrim(${t.bucket}) <> '' AND position('/' in ${t.bucket}) = 0`),
  objectKeyCheck: check("result_history_archives_object_key_check", sql`btrim(${t.objectKey}) <> '' AND ${t.objectKey} !~ '^/|(^|/)[.]{1,2}(/|$)|//'`),
  generationCheck: check("result_history_archives_generation_check", sql`${t.generation} ~ '^[1-9][0-9]{0,19}$'`),
  crc32cCheck: check("result_history_archives_crc32c_check", sql`${t.crc32c} ~ '^[A-Za-z0-9+/]{6}==$'`),
}));

// Attempt-history storage keeps the complete PG JSONB source in immutable GCS
// and leaves a compact SQL projection online only after 0208's consumer proof.
export const attemptEvidenceArchives = pgTable(
  "attempt_evidence_archives",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    sourceInstance: text("source_instance").notNull(),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    resultId: uuid("result_id"),
    simJobId: uuid("sim_job_id"),
    sourceSha256: text("source_sha256").notNull(),
    sourceByteSize: bigint("source_byte_size", { mode: "number" }).notNull(),
    historySeries: jsonb("history_series")
      .notNull()
      .$type<Array<Record<string, unknown>>>(),
    historyByteSize: bigint("history_byte_size", { mode: "number" }).notNull(),
    envelopeSha256: text("envelope_sha256").notNull(),
    envelopeByteSize: bigint("envelope_byte_size", {
      mode: "number",
    }).notNull(),
    storedSha256: text("stored_sha256").notNull(),
    storedByteSize: bigint("stored_byte_size", { mode: "number" }).notNull(),
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    generation: text("generation").notNull(),
    crc32c: text("crc32c").notNull(),
    verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull(),
  },
  (t) => ({
    objectUq: unique("attempt_evidence_archives_object_uq").on(
      t.bucket,
      t.objectKey,
      t.generation,
    ),
    sourceUq: unique("attempt_evidence_archives_source_uq").on(
      t.sourceInstance,
      t.resultAttemptId,
      t.envelopeSha256,
    ),
    attemptIdx: index("attempt_evidence_archives_attempt_source_idx").on(
      t.resultAttemptId,
      t.sourceSha256,
      t.sourceByteSize,
    ),
  }),
);

export const attemptEvidenceStoragePolicy = pgTable(
  "attempt_evidence_storage_policy",
  {
    id: integer("id").primaryKey(),
    shorteningEnabled: boolean("shortening_enabled").notNull(),
    stoppedProgressiveEnabled: boolean("stopped_progressive_enabled").notNull().default(false),
    shortProofsEnabled: boolean("short_proofs_enabled").notNull().default(false),
    shortProofCanaryAttemptId: uuid("short_proof_canary_attempt_id"),
    tinyHistoriesEnabled: boolean("tiny_histories_enabled").notNull().default(false),
    tinyHistoryCanaryAttemptId: uuid("tiny_history_canary_attempt_id"),
    canonicalHistorySubtreesEnabled: boolean("canonical_history_subtrees_enabled").notNull().default(false),
    canonicalHistoryCanaryResultId: uuid("canonical_history_canary_result_id"),
    hzRetainedEnabled: boolean("hz_retained_enabled").notNull().default(false),
    hzSettledReceiptsEnabled: boolean("hz_settled_receipts_enabled").notNull().default(false),
    hzWorkerOnly: boolean("hz_worker_only").notNull().default(false),
    progressiveSourceScope: text("progressive_source_scope").notNull().default("legacy"),
    canaryAttemptId: uuid("canary_attempt_id"),
    consumerContractVersion: integer("consumer_contract_version").notNull(),
    minLogicalBytes: integer("min_logical_bytes").notNull(),
    minNetValueBytes: integer("min_net_value_bytes").notNull(),
    maxSourceBytes: integer("max_source_bytes").notNull(),
    uransMaxSourceBytes: integer("urans_max_source_bytes"),
    initialSubset: text("initial_subset").notNull(),
  },
);

export const resultHistorySubtreeRefs = pgTable("result_history_subtree_refs", {
  id: uuid("id").primaryKey().defaultRandom(),
  resultId: uuid("result_id").notNull().references(() => results.id,{onDelete:"cascade"}),
  sourceKind: text("source_kind").notNull(),
  sourceAttemptId: uuid("source_attempt_id").notNull(),
  sourceArchiveId: uuid("source_archive_id").notNull(),
  selectedAttemptAtBind: uuid("selected_attempt_at_bind"),
  originalValueBytes: integer("original_value_bytes").notNull(),
  createdAt: timestamp("created_at",{withTimezone:true}).notNull().default(sql`clock_timestamp()`),
  appReadbackAt: timestamp("app_readback_at",{withTimezone:true}),
},(t)=>({
  attemptOwner: foreignKey({name:"result_subtree_attempt_owner_fk",columns:[t.sourceAttemptId,t.resultId],
    foreignColumns:[resultAttempts.id,resultAttempts.resultId]}).onDelete("cascade"),
  projection: foreignKey({name:"result_subtree_projection_fk",columns:[t.sourceAttemptId,t.sourceArchiveId],
    foreignColumns:[attemptEvidenceHistoryProjections.resultAttemptId,attemptEvidenceHistoryProjections.archiveId]}).onDelete("cascade"),
}));

export const attemptEvidenceHistoryProjections = pgTable(
  "attempt_evidence_history_projections",
  {
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    archiveId: uuid("archive_id")
      .notNull()
      .references(() => attemptEvidenceArchives.id, { onDelete: "cascade" }),
    projection: jsonb("projection").notNull().$type<Record<string, unknown>>(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull(),
  },
  (t) => ({
    primary: primaryKey({
      columns: [t.resultAttemptId, t.archiveId],
      name: "attempt_evidence_history_projections_pk",
    }),
  }),
);

export const attemptEvidenceStorageEvents = pgTable(
  "attempt_evidence_storage_events",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    archiveId: uuid("archive_id")
      .notNull()
      .references(() => attemptEvidenceArchives.id, { onDelete: "cascade" }),
    action: text("action").notNull().$type<"shorten" | "restore">(),
    transactionId: text("transaction_id").notNull(),
    verification: jsonb("verification")
      .notNull()
      .$type<Record<string, unknown>>(),
    sourceStoredBytes: bigint("source_stored_bytes", {
      mode: "number",
    }).notNull(),
    resultStoredBytes: bigint("result_stored_bytes", { mode: "number" }),
    projectionValueBytes: bigint("projection_value_bytes", { mode: "number" }),
    verificationValueBytes: bigint("verification_value_bytes", {
      mode: "number",
    }),
    netValueBytesSaved: bigint("net_value_bytes_saved", { mode: "number" }),
    completed: boolean("completed").notNull(),
    appReadbackAt: timestamp("app_readback_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull(),
  },
  (t) => ({
    ownerUq: unique("attempt_evidence_storage_events_owner_uq").on(
      t.resultAttemptId,
      t.id,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 10. Result classifications and fitted polar cache — solver evidence stays
//    immutable, while this derived layer tells the product which evidence is
//    accepted, provisional, superseded, or rejected for polar display/search.
// ---------------------------------------------------------------------------
export const resultClassifications = pgTable(
  "result_classifications",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "cascade",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "cascade" },
    ),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    regime: regimeEnum("regime"),
    classifierVersion: text("classifier_version").notNull(),
    state: resultClassificationStateEnum("state").notNull(),
    region: resultClassificationRegionEnum("region")
      .notNull()
      .default("unknown"),
    confidence: doublePrecision("confidence").notNull().default(1),
    reasons: text("reasons")
      .array()
      .notNull()
      .default(sql`'{}'::text[]`),
    supersededByResultId: uuid("superseded_by_result_id").references(
      (): AnyPgColumn => results.id,
      {
        onDelete: "set null",
      },
    ),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "result_classifications_attempt_owner_fk",
    }).onDelete("cascade"),
    resultUq: uniqueIndex("result_classifications_result_uq").on(t.resultId),
    attemptUq: uniqueIndex("result_classifications_attempt_uq").on(
      t.resultAttemptId,
    ),
    polarIdx: index("result_classifications_polar_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.state,
      t.aoaDeg,
    ),
  }),
);

export const resultReviewVerdicts = pgTable(
  "result_review_verdicts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    resultId: uuid("result_id")
      .notNull()
      .references((): AnyPgColumn => results.id, { onDelete: "cascade" }),
    verdict: text("verdict").notNull(),
    note: text("note"),
    reviewer: text("reviewer").notNull(),
    createdAt: ts().notNull().defaultNow(),
    revokedAt: ts(),
    revokedBy: text("revoked_by"),
  },
  (t) => ({
    verdictCheck: check(
      "result_review_verdicts_verdict_check",
      sql`${t.verdict} IN ('waive', 'exclude', 'defer')`,
    ),
    activeResultIdx: index("result_review_verdicts_active_result_idx")
      .on(t.resultId)
      .where(sql`${t.revokedAt} IS NULL`),
    resultHistoryIdx: index("result_review_verdicts_result_history_idx").on(
      t.resultId,
      t.createdAt,
    ),
  }),
);

export const polarFitSets = pgTable(
  "polar_fit_sets",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    fitVersion: text("fit_version").notNull(),
    evidenceSignature: text("evidence_signature").notNull(),
    status: polarFitStatusEnum("status").notNull(),
    confidence: doublePrecision("confidence").notNull().default(0),
    acceptedPointCount: integer("accepted_point_count").notNull().default(0),
    provisionalPointCount: integer("provisional_point_count")
      .notNull()
      .default(0),
    rejectedPointCount: integer("rejected_point_count").notNull().default(0),
    reynolds: bigint("reynolds", { mode: "number" }),
    mach: doublePrecision("mach"),
    ldmax: doublePrecision("ldmax"),
    alphaLdmax: doublePrecision("alpha_ldmax"),
    // Fine refinement targets computed inside buildPolarFit (densified argmax /
    // root near the coarse grid value, canonical 0.01°) — see spec §8.
    alphaLdmaxFine: doublePrecision("alpha_ldmax_fine"),
    alphaClZeroFine: doublePrecision("alpha_cl_zero_fine"),
    alphaClmaxFine: doublePrecision("alpha_cl_max_fine"),
    clmax: doublePrecision("clmax"),
    alphaClmax: doublePrecision("alpha_clmax"),
    cdmin: doublePrecision("cdmin"),
    clAtCdmin: doublePrecision("cl_at_cdmin"),
    cd0: doublePrecision("cd0"),
    cm0: doublePrecision("cm0"),
    aoaMin: doublePrecision("aoa_min"),
    aoaMax: doublePrecision("aoa_max"),
    isCurrent: boolean("is_current").notNull().default(true),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    fitUq: uniqueIndex("polar_fit_sets_signature_uq").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.fitVersion,
      t.evidenceSignature,
    ),
    currentUq: uniqueIndex("polar_fit_sets_current_uq")
      .on(t.airfoilId, t.simulationPresetRevisionId)
      .where(sql`${t.isCurrent}`),
    airfoilIdx: index("polar_fit_sets_airfoil_idx").on(
      t.airfoilId,
      t.isCurrent,
      t.status,
    ),
    revisionIdx: index("polar_fit_sets_revision_idx").on(
      t.simulationPresetRevisionId,
    ),
  }),
);

export const polarFitPoints = pgTable(
  "polar_fit_points",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    fitSetId: uuid("fit_set_id")
      .notNull()
      .references(() => polarFitSets.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    cl: doublePrecision("cl").notNull(),
    cd: doublePrecision("cd").notNull(),
    cm: doublePrecision("cm").notNull(),
    clCd: doublePrecision("cl_cd").notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    fitSetIdx: index("polar_fit_points_fit_set_idx").on(t.fitSetId),
    fitAoaUq: uniqueIndex("polar_fit_points_aoa_uq").on(t.fitSetId, t.aoaDeg),
  }),
);

// ---------------------------------------------------------------------------
// Public polar compatibility cache — evidence-derived read model spanning
// value-identical immutable setup revisions. Revision-scoped polar_fit_sets
// remain authoritative for campaign/refinement work; these tables exist so a
// public series can combine evidence split only by sweep/batch revisions
// without relabelling that evidence as belonging to one canonical revision.
// ---------------------------------------------------------------------------
export const polarCompatibilityFitSets = pgTable(
  "polar_compatibility_fit_sets",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    compatibilityVersion: text("compatibility_version").notNull(),
    compatibilityHash: text("compatibility_hash").notNull(),
    fitVersion: text("fit_version").notNull(),
    evidenceSignature: text("evidence_signature").notNull(),
    status: polarFitStatusEnum("status").notNull(),
    confidence: doublePrecision("confidence").notNull().default(0),
    acceptedPointCount: integer("accepted_point_count").notNull().default(0),
    provisionalPointCount: integer("provisional_point_count")
      .notNull()
      .default(0),
    rejectedPointCount: integer("rejected_point_count").notNull().default(0),
    conflictPointCount: integer("conflict_point_count").notNull().default(0),
    reynolds: bigint("reynolds", { mode: "number" }),
    mach: doublePrecision("mach"),
    ldmax: doublePrecision("ldmax"),
    alphaLdmax: doublePrecision("alpha_ldmax"),
    alphaLdmaxFine: doublePrecision("alpha_ldmax_fine"),
    alphaClZeroFine: doublePrecision("alpha_cl_zero_fine"),
    alphaClmaxFine: doublePrecision("alpha_cl_max_fine"),
    clmax: doublePrecision("clmax"),
    alphaClmax: doublePrecision("alpha_clmax"),
    cdmin: doublePrecision("cdmin"),
    clAtCdmin: doublePrecision("cl_at_cdmin"),
    cd0: doublePrecision("cd0"),
    cm0: doublePrecision("cm0"),
    aoaMin: doublePrecision("aoa_min"),
    aoaMax: doublePrecision("aoa_max"),
    isCurrent: boolean("is_current").notNull().default(true),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    signatureUq: uniqueIndex("polar_compatibility_fit_sets_signature_uq").on(
      t.airfoilId,
      t.compatibilityVersion,
      t.compatibilityHash,
      t.fitVersion,
      t.evidenceSignature,
    ),
    currentUq: uniqueIndex("polar_compatibility_fit_sets_current_uq")
      .on(t.airfoilId, t.compatibilityVersion, t.compatibilityHash)
      .where(sql`${t.isCurrent}`),
    airfoilIdx: index("polar_compatibility_fit_sets_airfoil_idx").on(
      t.airfoilId,
      t.isCurrent,
      t.status,
    ),
    compatibilityIdx: index(
      "polar_compatibility_fit_sets_compatibility_idx",
    ).on(t.compatibilityVersion, t.compatibilityHash),
  }),
);

export const polarCompatibilityFitPoints = pgTable(
  "polar_compatibility_fit_points",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    fitSetId: uuid("fit_set_id")
      .notNull()
      .references(() => polarCompatibilityFitSets.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    cl: doublePrecision("cl").notNull(),
    cd: doublePrecision("cd").notNull(),
    cm: doublePrecision("cm").notNull(),
    clCd: doublePrecision("cl_cd").notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    fitSetIdx: index("polar_compatibility_fit_points_fit_set_idx").on(
      t.fitSetId,
    ),
    fitAoaUq: uniqueIndex("polar_compatibility_fit_points_aoa_uq").on(
      t.fitSetId,
      t.aoaDeg,
    ),
  }),
);

export const polarCompatibilityFitMembers = pgTable(
  "polar_compatibility_fit_members",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    fitSetId: uuid("fit_set_id")
      .notNull()
      .references(() => polarCompatibilityFitSets.id, { onDelete: "cascade" }),
    resultId: uuid("result_id")
      .notNull()
      .references(() => results.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    role: text("role").notNull(),
    selectionRank: integer("selection_rank").notNull(),
    selectionReason: text("selection_reason").notNull(),
    classificationState: resultClassificationStateEnum(
      "classification_state",
    ).notNull(),
    classificationRegion: resultClassificationRegionEnum(
      "classification_region",
    ).notNull(),
    classificationReasons: text("classification_reasons")
      .array()
      .notNull()
      .default(sql`'{}'::text[]`),
    classificationConfidence: doublePrecision(
      "classification_confidence",
    ).notNull(),
    reviewVerdict: text("review_verdict"),
    fidelity: text("fidelity"),
    regime: regimeEnum("regime"),
    cl: doublePrecision("cl").notNull(),
    cd: doublePrecision("cd").notNull(),
    cm: doublePrecision("cm"),
    clCd: doublePrecision("cl_cd"),
    clStd: doublePrecision("cl_std"),
    cdStd: doublePrecision("cd_std"),
    cmStd: doublePrecision("cm_std"),
    stalled: boolean("stalled").notNull(),
    unsteady: boolean("unsteady").notNull(),
    converged: boolean("converged").notNull(),
    resultUpdatedAt: timestamp("result_updated_at", {
      withTimezone: true,
    }).notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    roleCheck: check(
      "polar_compatibility_fit_members_role_check",
      sql`${t.role} IN ('selected', 'shadowed', 'conflict')`,
    ),
    fitResultUq: uniqueIndex("polar_compatibility_fit_members_result_uq").on(
      t.fitSetId,
      t.resultId,
    ),
    fitRoleIdx: index("polar_compatibility_fit_members_fit_role_idx").on(
      t.fitSetId,
      t.role,
      t.aoaDeg,
    ),
    resultIdx: index("polar_compatibility_fit_members_result_idx").on(
      t.resultId,
    ),
    revisionIdx: index("polar_compatibility_fit_members_revision_idx").on(
      t.simulationPresetRevisionId,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 11. Sim jobs — maps Postgres intent to a Python engine job_id (two-wave).
// ---------------------------------------------------------------------------
export const simJobs = pgTable(
  "sim_jobs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    engineJobId: text("engine_job_id"),
    methodKey: text("method_key"),
    solverImplementationId: uuid("solver_implementation_id").references(
      () => solverImplementations.id,
    ),
    solverRuntimeBuildId: uuid("solver_runtime_build_id").references(
      () => solverRuntimeBuilds.id,
    ),
    solverExecutionPoolId: uuid("solver_execution_pool_id").references(
      () => solverExecutionPools.id,
    ),
    parentJobId: uuid("parent_job_id").references(
      (): AnyPgColumn => simJobs.id,
      { onDelete: "set null" },
    ),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    bcIds: jsonb("bc_ids").$type<string[]>().notNull(),
    simulationPresetRevisionId: uuid(
      "simulation_preset_revision_id",
    ).references(() => simulationPresetRevisions.id),
    campaignId: uuid("campaign_id").references(
      (): AnyPgColumn => simCampaigns.id,
      { onDelete: "set null" },
    ),
    jobKind: text("job_kind").notNull().default("sweep"), // sweep | targeted
    referenceChordM: doublePrecision("reference_chord_m").notNull(),
    wave: integer("wave").notNull().default(1),
    status: simJobStatusEnum("status").notNull().default("pending"),
    totalCases: integer("total_cases").notNull().default(0),
    completedCases: integer("completed_cases").notNull().default(0),
    /** Durable scheduler admission weight. This is execution policy metadata,
     * not part of the immutable physical/numerical setup revision. */
    admissionCpuSlots: integer("admission_cpu_slots").notNull().default(1),
    requestPayload: jsonb("request_payload"),
    engineState: text("engine_state"),
    error: text("error"),
    // Exclusive, renewable evidence-ingest ownership. The token belongs to
    // one sweeper process; expiry makes a crashed owner's job recoverable
    // without holding a transaction across engine/media work.
    ingestLeaseToken: text("ingest_lease_token"),
    ingestLeasePreviousStatus: simJobStatusEnum("ingest_lease_previous_status"),
    ingestLeaseClaimedAt: timestamp("ingest_lease_claimed_at", {
      withTimezone: true,
    }),
    ingestLeaseExpiresAt: timestamp("ingest_lease_expires_at", {
      withTimezone: true,
    }),
    submittedAt: ts(),
    polledAt: ts(),
    ingestedAt: ts(),
    finishedAt: ts(),
    strippedAt: timestamp("stripped_at", { withTimezone: true }),
    stripReport: jsonb("strip_report").$type<{
      bytes_freed?: number;
      files_removed?: number;
      kept_case_state?: boolean;
      note?: string;
    }>(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    syncPromiseIdentityIdx: index("sim_jobs_sync_promise_identity_idx").on(
      sql`(${t.requestPayload}->>'syncPromiseId')`,
    ),
    remoteWorkerIdentityIdx: index("sim_jobs_remote_worker_identity_idx")
      .on(
        sql`(${t.requestPayload}->>'upstreamBaseUrl')`,
        sql`(${t.requestPayload}->>'syncPromiseId')`,
        t.id,
      )
      .where(sql`${t.requestPayload}->>'remoteSolver' = 'true'`),
    remotePayloadCleanupIdx: index("sim_jobs_remote_payload_cleanup_idx")
      .on(t.updatedAt, t.id)
      .where(sql`(
        ${t.requestPayload} ? 'remoteSolver'
        OR ${t.requestPayload} ? 'solverId'
        OR ${t.requestPayload} ? 'syncPromiseId'
        OR ${t.requestPayload} ? 'upstreamBaseUrl'
        OR ${t.requestPayload} ? 'remoteProgressiveExecution'
      )`),
    runtimeBuildOwnerFk: foreignKey({
      columns: [t.solverRuntimeBuildId, t.solverImplementationId],
      foreignColumns: [
        solverRuntimeBuilds.id,
        solverRuntimeBuilds.solverImplementationId,
      ],
      name: "sim_jobs_runtime_build_owner_fk",
    }),
    executionPoolOwnerFk: foreignKey({
      columns: [t.solverExecutionPoolId, t.solverImplementationId],
      foreignColumns: [
        solverExecutionPools.id,
        solverExecutionPools.solverImplementationId,
      ],
      name: "sim_jobs_execution_pool_owner_fk",
    }),
    runtimeShapeCheck: check(
      "sim_jobs_runtime_shape_check",
      sql`(${t.solverRuntimeBuildId} IS NULL AND ${t.solverExecutionPoolId} IS NULL) OR ${t.solverImplementationId} IS NOT NULL`,
    ),
    methodKeyCheck: check(
      "sim_jobs_method_key_check",
      sql`${t.methodKey} IS NULL OR btrim(${t.methodKey}) <> ''`,
    ),
    admissionCpuSlotsCheck: check(
      "sim_jobs_admission_cpu_slots_check",
      sql`${t.admissionCpuSlots} >= 1`,
    ),
    noDirectFullRequestCheck: check(
      "sim_jobs_no_direct_full_request_check",
      sql`${t.requestPayload} IS NULL OR NOT (
        ${t.requestPayload} ? 'uransRequestId'
        AND ${t.requestPayload} ->> 'uransFidelity' = 'full'
        AND NOT (${t.requestPayload} ? 'verifyQueueItemId')
      )`,
    ),
    statusIdx: index("sim_jobs_status_idx").on(t.status),
    ingestLeasePreviousStatusCheck: check(
      "sim_jobs_ingest_lease_previous_status_check",
      sql`${t.ingestLeasePreviousStatus} IS NULL OR ${t.ingestLeasePreviousStatus} <> 'ingesting'`,
    ),
    engineJobIdx: index("sim_jobs_engine_job_idx").on(t.engineJobId),
    recentlyIngestedIdx: index("sim_jobs_recent_media_ingestion_idx")
      .on(t.ingestedAt, t.id)
      .where(sql`${t.ingestedAt} IS NOT NULL`),
    closedProgressiveFirstAttemptIdx: index("sim_jobs_closed_progressive_first_attempt_idx")
      .on(t.ingestedAt, t.id)
      .where(sql`${t.strippedAt} IS NULL AND ${t.ingestedAt} IS NOT NULL
        AND ${t.engineJobId} = ${t.id}::text
        AND ${t.requestPayload} ? 'remoteProgressiveExecution'
        AND NOT (coalesce(${t.stripReport}, '{}'::jsonb) ?| ARRAY['closedProgressiveFiles', 'closedProgressiveScan'])`),
    directTerminalRetentionIdx: index("sim_jobs_direct_terminal_retention_idx")
      .on(sql`COALESCE(${t.finishedAt}, ${t.ingestedAt}, ${t.updatedAt}, ${t.createdAt})`, t.id)
      .where(sql`${t.status} IN ('done', 'failed', 'cancelled')
        AND ${t.engineJobId} IS NOT NULL
        AND NOT coalesce(${t.requestPayload} ? 'remoteProgressiveExecution', false)`),
    solverImplementationIdx: index("sim_jobs_solver_implementation_idx").on(
      t.solverImplementationId,
    ),
    solverRuntimeBuildIdx: index("sim_jobs_solver_runtime_build_idx").on(
      t.solverRuntimeBuildId,
    ),
    solverExecutionPoolIdx: index("sim_jobs_solver_execution_pool_idx").on(
      t.solverExecutionPoolId,
    ),
    airfoilIdx: index("sim_jobs_airfoil_idx").on(t.airfoilId),
    presetRevisionIdx: index("sim_jobs_preset_revision_idx").on(
      t.simulationPresetRevisionId,
    ),
    campaignIdx: index("sim_jobs_campaign_idx").on(t.campaignId),
    parentJobIdx: index("sim_jobs_parent_job_idx").on(t.parentJobId),
    ingestLeaseIdx: index("sim_jobs_ingest_lease_idx").on(
      t.status,
      t.ingestLeaseExpiresAt,
    ),
  }),
);

/** Durable post-cutover liveness proof. `routed` means a job for the newly
 * created campaign generation was stamped with the exact 2606 implementation
 * and pool; `evidence` additionally proves ingestion from the attested runtime
 * build. Status is monotonic and remains pending across deploy retries. */
export const solverCutoverContinuationChecks = pgTable(
  "solver_cutover_continuation_checks",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    canaryAttestationId: uuid("canary_attestation_id")
      .notNull()
      .references(() => solverEngineCanaryAttestations.id)
      .unique(),
    status: text("status").notNull().default("pending"),
    simJobId: uuid("sim_job_id").references(() => simJobs.id, {
      onDelete: "set null",
    }),
    evidenceResultId: uuid("evidence_result_id").references(() => results.id, {
      onDelete: "set null",
    }),
    lastError: text("last_error"),
    createdAt: ts().notNull().defaultNow(),
    checkedAt: ts().notNull().defaultNow(),
    routedAt: ts(),
    evidenceAt: ts(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    statusCheck: check(
      "solver_cutover_continuation_checks_status_check",
      sql`${t.status} IN ('pending', 'routed', 'evidence', 'not_required')`,
    ),
    stageShapeCheck: check(
      "solver_cutover_continuation_checks_stage_shape_check",
      sql`(${t.status} = 'pending' AND ${t.simJobId} IS NULL AND ${t.evidenceResultId} IS NULL AND ${t.routedAt} IS NULL AND ${t.evidenceAt} IS NULL)
        OR (${t.status} = 'routed' AND ${t.simJobId} IS NOT NULL AND ${t.evidenceResultId} IS NULL AND ${t.routedAt} IS NOT NULL AND ${t.evidenceAt} IS NULL)
        OR (${t.status} = 'evidence' AND ${t.simJobId} IS NOT NULL AND ${t.evidenceResultId} IS NOT NULL AND ${t.routedAt} IS NOT NULL AND ${t.evidenceAt} IS NOT NULL)
        OR (${t.status} = 'not_required' AND ${t.simJobId} IS NULL AND ${t.evidenceResultId} IS NULL AND ${t.routedAt} IS NULL AND ${t.evidenceAt} IS NULL)`,
    ),
    statusCheckedIdx: index(
      "solver_cutover_continuation_checks_status_checked_idx",
    ).on(t.status, t.checkedAt),
  }),
);

// ---------------------------------------------------------------------------
// 12. Sweeper state — single control row (id = 1).
// ---------------------------------------------------------------------------
export const sweeperState = pgTable(
  "sweeper_state",
  {
    id: integer("id").primaryKey().default(1),
    closedProgressiveRetentionAfterId: uuid("closed_progressive_retention_after_id"),
    closedProgressiveRetentionPreferFirstAttempt: boolean("closed_progressive_retention_prefer_first_attempt")
      .notNull().default(true),
    enabled: boolean("enabled").notNull().default(false),
    // 0 = auto: derive concurrent polar-job admission from the worker token
    // budget (or the visible cpuSlots cap). A positive value is an explicit
    // API-only override; it must never remain an invisible legacy ceiling.
    maxConcurrentJobs: integer("max_concurrent_jobs").notNull().default(0),
    // THE single global solver-capacity setting ("OpenFOAM CPU slots").
    // 0 = auto: submit jobs without a cpu_budget cap so the engine resolves its
    // own worker budget — exactly the pre-campaign effective behavior (scheduling
    // profiles defaulted cpuBudget to NULL). Job building passes a positive value
    // into the engine `resources` block, and auto job admission follows this
    // same capacity instead of a separate hidden ceiling.
    cpuSlots: integer("cpu_slots").notNull().default(0),
    // Engine-down backoff (spec §7): set when a submit-path probe/submit fails
    // with a connection error, cleared on the first successful probe/submit.
    // While set, Queue + campaign pages show one truthful "Engine unreachable
    // since …" banner; job status `failed` stays reserved for jobs the engine
    // actually rejected/ran.
    engineUnreachableSince: ts(),
    pollIntervalMs: integer("poll_interval_ms").notNull().default(5000),
    submitIntervalMs: integer("submit_interval_ms").notNull().default(15000),
    heartbeatAt: ts(),
    // Liveness/progress split (migration 0033): heartbeatAt is written by an
    // INDEPENDENT 15 s timer in the sweeper process (pure liveness — stale >90 s
    // now really means process death), while these two are stamped by the loop
    // at tick begin/end (pure progress). A fresh heartbeat with a started-but-
    // not-completed tick older than 5 min derives the AMBER tick_stalled state
    // instead of a false red "PROCESS NOT RUNNING" (2026-07-06 prod incident:
    // one hung engine HTTP call starved the in-tick heartbeat writes).
    lastTickStartedAt: ts(),
    lastTickCompletedAt: ts(),
    // Storage admission is a scheduler gate, not a campaign lifecycle state.
    // Persist the last real engine measurement so Queue/campaign surfaces can
    // explain why an enabled scheduler is intentionally not submitting work.
    diskAdmissionBlocked: boolean("disk_admission_blocked")
      .notNull()
      .default(false),
    diskAdmissionReason: text("disk_admission_reason"),
    diskUsedPct: doublePrecision("disk_used_pct"),
    diskFreeBytes: bigint("disk_free_bytes", { mode: "number" }),
    diskRequiredFreeBytes: bigint("disk_required_free_bytes", {
      mode: "number",
    }),
    diskCheckedAt: timestamp("disk_checked_at", { withTimezone: true }),
    // A critical current-generation solver outcome closes only NEW admission;
    // already-submitted work keeps running and reconciliation/ingest remain
    // live.  `admissionFenceActive` is the current operational latch.  The
    // last-* fields survive an explicit re-enable so an operator can still see
    // exactly why the automatic fence fired without conflating that history
    // with a later ordinary pause.
    admissionFenceActive: boolean("admission_fence_active")
      .notNull()
      .default(false),
    lastAdmissionFenceAt: timestamp("last_admission_fence_at", {
      withTimezone: true,
    }),
    lastAdmissionFenceReason: text("last_admission_fence_reason"),
    lastAdmissionFenceTriggerKey: text("last_admission_fence_trigger_key"),
    lastAdmissionFenceDetails: jsonb("last_admission_fence_details").$type<
      Record<string, unknown>
    >(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    admissionFenceShapeCheck: check(
      "sweeper_state_admission_fence_shape_check",
      sql`NOT ${t.admissionFenceActive} OR (
      ${t.enabled} = false
      AND ${t.maxConcurrentJobs} = 0
      AND ${t.cpuSlots} = 0
      AND ${t.lastAdmissionFenceAt} IS NOT NULL
      AND btrim(COALESCE(${t.lastAdmissionFenceReason}, '')) <> ''
      AND btrim(COALESCE(${t.lastAdmissionFenceTriggerKey}, '')) <> ''
      AND ${t.lastAdmissionFenceDetails} IS NOT NULL
    )`,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 12b. Simulation campaigns — user-launched batch execution records (spec:
//     docs/simulation-campaigns-spec.md §3.1). Campaigns own NO physics values:
//     every condition pins an immutable simulation_preset_revisions row, and
//     points/lanes/progress are pure execution ledger state. Status/state
//     domains are plain text (Python-mirroring/growing domains policy above).
// ---------------------------------------------------------------------------
export const simCampaigns = pgTable(
  "sim_campaigns",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    slug: text("slug").notNull(), // auto-suffixed -2, -3 on collision at launch
    name: text("name").notNull(),
    notes: text("notes"),
    status: text("status").notNull().default("active"), // active | paused | attention | completed | cancelled | archived
    priority: integer("priority").notNull().default(5),
    idempotencyKey: text("idempotency_key").notNull(), // client-generated at Review; replay returns the existing campaign
    currentPlanRevisionId: uuid("current_plan_revision_id").references(
      (): AnyPgColumn => simCampaignPlanRevisions.id,
    ),
    currentConditionGeneration: integer("current_condition_generation")
      .notNull()
      .default(1),
    closedWithFailedCount: integer("closed_with_failed_count"), // set by "Close with failures"
    closedWithRejectedCount: integer("closed_with_rejected_count"), // set alongside; null on pre-0028 closes (unknown, not zero)
    completedAt: ts(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    slugUq: uniqueIndex("sim_campaigns_slug_uq").on(t.slug),
    idempotencyKeyUq: uniqueIndex("sim_campaigns_idempotency_key_uq").on(
      t.idempotencyKey,
    ),
    statusIdx: index("sim_campaigns_status_idx").on(t.status),
    priorityCheck: check(
      "sim_campaigns_priority_check",
      sql`${t.priority} >= 0 AND ${t.priority} <= 9`,
    ),
    conditionGenerationCheck: check(
      "sim_campaigns_condition_generation_check",
      sql`${t.currentConditionGeneration} > 0`,
    ),
  }),
);

// Append-only lifecycle provenance. Campaign status is the current scheduling
// state; this ledger explains who changed it, why, and when without overwriting
// earlier operational history. The API never asks users to infer pause/resume
// provenance from a mutable `updatedAt` timestamp.
export const simCampaignLifecycleEvents = pgTable(
  "sim_campaign_lifecycle_events",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    action: text("action").notNull(), // pause | resume | cancel | close | archive | unarchive
    fromStatus: text("from_status").notNull(),
    toStatus: text("to_status").notNull(),
    actor: text("actor"),
    reason: text("reason"),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    campaignCreatedIdx: index(
      "sim_campaign_lifecycle_events_campaign_created_idx",
    ).on(t.campaignId, t.createdAt),
    actionCheck: check(
      "sim_campaign_lifecycle_events_action_check",
      sql`${t.action} IN ('pause', 'resume', 'cancel', 'close', 'archive', 'unarchive')`,
    ),
  }),
);

// Campaign membership includes explicit selection and durable catalog expansion.
export const simCampaignAirfoils = pgTable(
  "sim_campaign_airfoils",
  {
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.campaignId, t.airfoilId] }),
    airfoilIdx: index("sim_campaign_airfoils_airfoil_idx").on(t.airfoilId),
  }),
);

export const catalogProfileEvents = pgTable(
  "catalog_profile_events",
  {
    airfoilId: uuid("airfoil_id")
      .primaryKey()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    registeredAt: timestamp("registered_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    registeredIdx: index("catalog_profile_events_registered_idx").on(
      table.registeredAt,
      table.airfoilId,
    ),
  }),
);

export const campaignCatalogBoundaries = pgTable(
  "campaign_catalog_boundaries",
  {
    campaignId: uuid("campaign_id")
      .primaryKey()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    openedAt: timestamp("opened_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
);

export const campaignCatalogSnapshot = pgTable(
  "campaign_catalog_snapshot",
  {
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.campaignId, table.airfoilId] }),
  }),
);

export const campaignProfileExpansions = pgTable(
  "campaign_profile_expansions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    airfoilIds: uuid("airfoil_ids").array().notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (table) => ({
    campaignIdx: index("campaign_profile_expansions_campaign_idx").on(
      table.campaignId,
      table.createdAt,
    ),
    nonempty: check(
      "campaign_profile_expansions_nonempty",
      sql`cardinality(${table.airfoilIds}) > 0`,
    ),
  }),
);

export const campaignConditionScopes = pgTable(
  "campaign_condition_scopes",
  {
    conditionId: uuid("condition_id")
      .primaryKey()
      .references((): AnyPgColumn => simCampaignConditions.id, {
        onDelete: "cascade",
      }),
    angles: doublePrecision("angles").array().notNull(),
    sourcePlanRevisionId: uuid("source_plan_revision_id")
      .notNull()
      .references((): AnyPgColumn => simCampaignPlanRevisions.id),
  },
  (table) => ({
    finite: check(
      "campaign_condition_scopes_finite",
      sql`NOT ${table.angles} && ARRAY['NaN'::float8, 'Infinity'::float8, '-Infinity'::float8]`,
    ),
  }),
);

// Immutable result provenance for a finished benchmark after its scheduling
// campaign is removed. This is not a replacement campaign or a publication flag.
export const retainedFastV2Benchmarks = pgTable(
  "retained_fast_v2_benchmarks",
  {
    originalCampaignId: uuid("original_campaign_id").primaryKey(),
    benchmarkId: text("benchmark_id").notNull().unique(),
    sourceCampaignId: uuid("source_campaign_id").notNull().references(() => simCampaigns.id),
    proofHash: text("proof_hash").notNull(),
    proof: jsonb("proof").$type<Record<string, unknown>>().notNull(),
    retainedAt: timestamp("retained_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
    databaseActor: text("database_actor").notNull().default(sql`current_user`),
  },
  (table) => ({
    distinctSource: check("retained_fast_v2_benchmarks_check", sql`${table.originalCampaignId}<>${table.sourceCampaignId}`),
    benchmarkIdCheck: check("retained_fast_v2_benchmarks_benchmark_id_check",
      sql`${table.benchmarkId} ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$'`),
    proofHashCheck: check("retained_fast_v2_benchmarks_proof_hash_check", sql`${table.proofHash} ~ '^[a-f0-9]{64}$'`),
    proofCheck: check("retained_fast_v2_benchmarks_proof_check", sql`jsonb_typeof(${table.proof})='object'`),
  }),
);

// Append-only audit trail of the campaign's editable intent; also the
// optimistic-concurrency anchor for the plan-edit acknowledge protocol.
export const simCampaignPlanRevisions = pgTable(
  "sim_campaign_plan_revisions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    campaignId: uuid("campaign_id")
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    // SQL guards permit this alternative owner only for the exact finished
    // benchmark transfer, without changing any immutable revision content.
    retainedBenchmarkCampaignId: uuid("retained_benchmark_campaign_id")
      .references(() => retainedFastV2Benchmarks.originalCampaignId),
    revisionNumber: integer("revision_number").notNull(),
    kind: text("kind").notNull(), // initial | edit | force_release | engine_cutover
    plan: jsonb("plan").$type<Record<string, unknown>>().notNull(), // canonical byte-stable plan document (spec §3.1)
    summary: jsonb("summary").$type<Record<string, unknown>>().notNull(),
    createdBy: text("created_by"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    revisionUq: uniqueIndex("sim_campaign_plan_revisions_revision_uq").on(
      t.campaignId,
      t.revisionNumber,
    ),
    campaignIdx: index("sim_campaign_plan_revisions_campaign_idx").on(
      t.campaignId,
    ),
    retainedRevisionUq: uniqueIndex("campaign_plan_retained_revision_uq")
      .on(t.retainedBenchmarkCampaignId, t.revisionNumber)
      .where(sql`${t.retainedBenchmarkCampaignId} IS NOT NULL`),
    retainedOwnerCheck: check("campaign_plan_retained_owner_check", sql`
      (${t.campaignId} IS NOT NULL AND ${t.retainedBenchmarkCampaignId} IS NULL)
      OR (${t.campaignId} IS NULL AND ${t.retainedBenchmarkCampaignId} IS NOT NULL)`),
  }),
);

export const simCampaignConditions = pgTable(
  "sim_campaign_conditions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    ord: integer("ord").notNull(),
    generation: integer("generation").notNull().default(1),
    // Provenance only — display reads the pinned revision snapshot, never live
    // registry rows.
    flowConditionId: uuid("flow_condition_id")
      .notNull()
      .references(() => flowConditions.id),
    referenceGeometryProfileId: uuid("reference_geometry_profile_id")
      .notNull()
      .references(() => referenceGeometryProfiles.id),
    presetId: uuid("preset_id")
      .notNull()
      .references(() => simulationPresets.id),
    // PINNED at creation, never re-pinned.
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id),
    // Cached from the pinned revision.
    reynolds: bigint("reynolds", { mode: "number" }).notNull(),
    mach: doublePrecision("mach"),
    status: text("status").notNull().default("active"), // active | kept | released | superseded
    supersedesConditionId: uuid("supersedes_condition_id").references(
      (): AnyPgColumn => simCampaignConditions.id,
      { onDelete: "set null" },
    ),
    supersededAt: timestamp("superseded_at", { withTimezone: true }),
    introducedInPlanRevisionId: uuid("introduced_in_plan_revision_id")
      .notNull()
      .references(() => simCampaignPlanRevisions.id),
    statusChangedInPlanRevisionId: uuid(
      "status_changed_in_plan_revision_id",
    ).references(() => simCampaignPlanRevisions.id),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    // Re-adding a released combo reactivates it only inside the current
    // generation. A solver cutover creates a successor generation instead of
    // ever relabelling the old condition/evidence.
    comboUq: uniqueIndex("sim_campaign_conditions_combo_uq").on(
      t.campaignId,
      t.flowConditionId,
      t.referenceGeometryProfileId,
      t.generation,
    ),
    campaignStatusIdx: index("sim_campaign_conditions_campaign_status_idx").on(
      t.campaignId,
      t.status,
    ),
    revisionIdx: index("sim_campaign_conditions_revision_idx").on(
      t.simulationPresetRevisionId,
    ),
    campaignGenerationIdx: index(
      "sim_campaign_conditions_campaign_generation_idx",
    ).on(t.campaignId, t.generation, t.status),
    supersedesUq: uniqueIndex("sim_campaign_conditions_supersedes_uq")
      .on(t.supersedesConditionId)
      .where(sql`${t.supersedesConditionId} IS NOT NULL`),
    generationCheck: check(
      "sim_campaign_conditions_generation_check",
      sql`${t.generation} > 0`,
    ),
    supersessionShapeCheck: check(
      "sim_campaign_conditions_supersession_shape_check",
      sql`(${t.status} = 'superseded' AND ${t.supersededAt} IS NOT NULL) OR (${t.status} <> 'superseded' AND ${t.supersededAt} IS NULL)`,
    ),
  }),
);

/** Audited, staged solver cutover for one campaign generation. Preparation
 * closes admission and pauses; finalization creates the successor generation;
 * completion is allowed only after the target execution pool is live. */
export const simCampaignSolverCutovers = pgTable(
  "sim_campaign_solver_cutovers",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    fromSolverImplementationId: uuid("from_solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    toSolverImplementationId: uuid("to_solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    canaryAttestationId: uuid("canary_attestation_id").references(
      () => solverEngineCanaryAttestations.id,
    ),
    sourcePlanRevisionId: uuid("source_plan_revision_id")
      .notNull()
      .references(() => simCampaignPlanRevisions.id),
    targetPlanRevisionId: uuid("target_plan_revision_id").references(
      () => simCampaignPlanRevisions.id,
    ),
    sourceGeneration: integer("source_generation").notNull(),
    targetGeneration: integer("target_generation").notNull(),
    priorCampaignStatus: text("prior_campaign_status").notNull(),
    status: text("status").notNull().default("prepared"),
    reason: text("reason"),
    preparedBy: text("prepared_by"),
    finalizedBy: text("finalized_by"),
    completedBy: text("completed_by"),
    sourceConditionCount: integer("source_condition_count")
      .notNull()
      .default(0),
    targetConditionCount: integer("target_condition_count")
      .notNull()
      .default(0),
    targetPointCount: integer("target_point_count").notNull().default(0),
    preparedAt: timestamp("prepared_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    finalizedAt: timestamp("finalized_at", { withTimezone: true }),
    completedAt: timestamp("completed_at", { withTimezone: true }),
  },
  (t) => ({
    campaignTargetGenerationUq: uniqueIndex(
      "sim_campaign_solver_cutovers_campaign_target_generation_uq",
    ).on(t.campaignId, t.targetGeneration),
    statusIdx: index("sim_campaign_solver_cutovers_status_idx").on(
      t.status,
      t.campaignId,
    ),
    generationCheck: check(
      "sim_campaign_solver_cutovers_generation_check",
      sql`${t.sourceGeneration} > 0 AND ${t.targetGeneration} = ${t.sourceGeneration} + 1`,
    ),
    statusCheck: check(
      "sim_campaign_solver_cutovers_status_check",
      sql`${t.status} IN ('prepared', 'finalized', 'completed')`,
    ),
    priorStatusCheck: check(
      "sim_campaign_solver_cutovers_prior_status_check",
      sql`${t.priorCampaignStatus} IN ('active', 'paused', 'attention')`,
    ),
    countsCheck: check(
      "sim_campaign_solver_cutovers_counts_check",
      sql`${t.sourceConditionCount} >= 0 AND ${t.targetConditionCount} >= 0 AND ${t.targetPointCount} >= 0`,
    ),
    distinctImplementationCheck: check(
      "sim_campaign_solver_cutovers_distinct_implementation_check",
      sql`${t.fromSolverImplementationId} <> ${t.toSolverImplementationId}`,
    ),
    stageShapeCheck: check(
      "sim_campaign_solver_cutovers_stage_shape_check",
      sql`(${t.status} = 'prepared' AND ${t.canaryAttestationId} IS NULL AND ${t.targetPlanRevisionId} IS NULL AND ${t.finalizedAt} IS NULL AND ${t.completedAt} IS NULL)
        OR (${t.status} = 'finalized' AND ${t.canaryAttestationId} IS NOT NULL AND ${t.targetPlanRevisionId} IS NOT NULL AND ${t.finalizedAt} IS NOT NULL AND ${t.completedAt} IS NULL)
        OR (${t.status} = 'completed' AND ${t.canaryAttestationId} IS NOT NULL AND ${t.targetPlanRevisionId} IS NOT NULL AND ${t.finalizedAt} IS NOT NULL AND ${t.completedAt} IS NOT NULL)`,
    ),
  }),
);

/** Exact eligible source-cell membership captured while finalization still
 * has the pre-release source grid. Continuation compares the live successor
 * grid to these rows, so unrelated older released points cannot widen the
 * proof and a deleted/replaced target point cannot be hidden by a count. */
export const simCampaignSolverCutoverPoints = pgTable(
  "sim_campaign_solver_cutover_points",
  {
    cutoverId: uuid("cutover_id")
      .notNull()
      .references(() => simCampaignSolverCutovers.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    sourceConditionId: uuid("source_condition_id")
      .notNull()
      .references(() => simCampaignConditions.id),
    targetConditionId: uuid("target_condition_id")
      .notNull()
      .references(() => simCampaignConditions.id),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    targetRevisionId: uuid("target_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({
      columns: [t.cutoverId, t.sourceConditionId, t.airfoilId, t.aoaDeg],
    }),
    targetCellUq: uniqueIndex(
      "sim_campaign_solver_cutover_points_target_cell_uq",
    ).on(t.cutoverId, t.targetConditionId, t.airfoilId, t.aoaDeg),
    campaignIdx: index("sim_campaign_solver_cutover_points_campaign_idx").on(
      t.campaignId,
      t.cutoverId,
    ),
  }),
);

// Materialized execution ledger: one row per requested solve cell. Writes are
// set-based (INSERT…SELECT ON CONFLICT DO NOTHING; UPDATE…FROM results).
export const simCampaignPoints = pgTable(
  "sim_campaign_points",
  {
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    conditionId: uuid("condition_id")
      .notNull()
      .references(() => simCampaignConditions.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(), // canonicalAoa at every write
    revisionId: uuid("revision_id").notNull(), // denormalized pin (join key with results)
    planRevisionNumber: integer("plan_revision_number").notNull(),
    state: text("state").notNull().default("requested"), // requested | released | terminal
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "set null",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    // Negative-α cells of symmetric airfoils; terminal immediately when the +α
    // source is terminal (spec §9).
    derivedBySymmetry: boolean("derived_by_symmetry").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sim_campaign_points_attempt_owner_fk",
    }).onDelete("no action"),
    pk: primaryKey({
      columns: [t.campaignId, t.conditionId, t.airfoilId, t.aoaDeg],
    }),
    requestedIdx: index("sim_campaign_points_requested_idx")
      .on(t.campaignId)
      .where(sql`${t.state} = 'requested'`),
    requestedRevisionIdx: index("sim_campaign_points_requested_revision_idx")
      .on(t.revisionId, t.airfoilId, t.aoaDeg)
      .where(sql`${t.state} = 'requested'`),
    resultIdx: index("sim_campaign_points_result_idx").on(t.resultId),
    resultAttemptIdx: index("sim_campaign_points_result_attempt_idx").on(
      t.resultAttemptId,
    ),
    conditionAoaIdx: index("sim_campaign_points_condition_aoa_idx").on(
      t.conditionId,
      t.aoaDeg,
      t.state,
    ),
    derivedTerminalIdx: index("sim_campaign_points_derived_terminal_idx")
      .on(sql`${t.updatedAt} DESC`)
      .where(sql`${t.derivedBySymmetry} AND ${t.state} = 'terminal'`),
  }),
);

// Counters — the only thing polled reads scan. Written at launch/plan-edit in
// the same transaction, incremented in the sweeper ingest path, healed by a
// low-frequency reconciler. Completion flip = counter comparison on ingest.
export const simCampaignProgress = pgTable(
  "sim_campaign_progress",
  {
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    conditionId: uuid("condition_id")
      .notNull()
      .references(() => simCampaignConditions.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    requested: integer("requested").notNull().default(0),
    solved: integer("solved").notNull().default(0),
    failed: integer("failed").notNull().default(0),
    running: integer("running").notNull().default(0),
    superseded: integer("superseded").notNull().default(0),
    derived: integer("derived").notNull().default(0),
    // Terminal-done points whose result CLASSIFIED rejected (physics-invalid
    // evidence). Excluded from solved — surfaced like failed so a campaign
    // never books a rejected point as solved work.
    rejected: integer("rejected").notNull().default(0),
    // Machine-owned PRECALC obligations which reached a terminal blocked
    // state. This is deliberately disjoint from failed/rejected: a physical
    // cell whose bounded PRECALC ledger is blocked is unavailable work, not a
    // human review item and not an ordinary RANS retry candidate.
    blocked: integer("blocked").notNull().default(0),
    // Open work which the engine-capability reconciler has already reopened
    // under a newer deterministic mesh-recovery strategy. This is progress,
    // not a terminal blocked point, so it is deliberately excluded from the
    // blocked conservation groups below.
    precalcMeshRepairing: integer("precalc_mesh_repairing")
      .notNull()
      .default(0),
    // Terminal blocked groups are mutually exclusive and exhaustive. The
    // database check below prevents a read-model drift where the headline
    // blocked count no longer agrees with its user-facing reasons.
    blockedMeshQuality: integer("blocked_mesh_quality").notNull().default(0),
    blockedPrecalcExhausted: integer("blocked_precalc_exhausted")
      .notNull()
      .default(0),
    blockedEngineSubmit: integer("blocked_engine_submit").notNull().default(0),
    blockedOther: integer("blocked_other").notNull().default(0),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.campaignId, t.conditionId, t.airfoilId] }),
    conditionIdx: index("sim_campaign_progress_condition_idx").on(
      t.conditionId,
    ),
    blockedAdmissionIdx: index("sim_campaign_progress_blocked_admission_idx")
      .on(t.campaignId, t.conditionId, t.airfoilId)
      .where(sql`${t.blocked} > 0`),
    remediationNonnegativeCheck: check(
      "sim_campaign_progress_remediation_nonnegative_check",
      sql`${t.precalcMeshRepairing} >= 0
        AND ${t.blockedMeshQuality} >= 0
        AND ${t.blockedPrecalcExhausted} >= 0
        AND ${t.blockedEngineSubmit} >= 0
        AND ${t.blockedOther} >= 0`,
    ),
    blockedReasonConservationCheck: check(
      "sim_campaign_progress_blocked_reason_conservation_check",
      sql`${t.blocked} = ${t.blockedMeshQuality}
        + ${t.blockedPrecalcExhausted}
        + ${t.blockedEngineSubmit}
        + ${t.blockedOther}`,
    ),
  }),
);

// One refinement track per (airfoil, condition, objective) — spec §8.
export const simCampaignLanes = pgTable(
  "sim_campaign_lanes",
  {
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    conditionId: uuid("condition_id")
      .notNull()
      .references(() => simCampaignConditions.id, { onDelete: "cascade" }),
    objective: text("objective").notNull(), // ld_max | cl_zero
    // awaiting_seed | iterating | converged_provisional | converged_final |
    // converged_window | converged_stale | stalled | insufficient_evidence |
    // failed | symmetric_definition
    state: text("state").notNull().default("awaiting_seed"),
    currentTargetAlpha: doublePrecision("current_target_alpha"),
    iterationCount: integer("iteration_count").notNull().default(0),
    // The fit convergence was judged against.
    witnessFitSetId: uuid("witness_fit_set_id").references(
      () => polarFitSets.id,
      { onDelete: "set null" },
    ),
    extraRoundsGranted: integer("extra_rounds_granted").notNull().default(0), // "Continue +N iterations"
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    pk: primaryKey({
      columns: [t.campaignId, t.airfoilId, t.conditionId, t.objective],
    }),
    stateIdx: index("sim_campaign_lanes_state_idx").on(
      t.campaignId,
      t.objective,
      t.state,
    ),
  }),
);

// Append-only refinement evidence: one row per lane iteration.
export const simCampaignLaneSteps = pgTable(
  "sim_campaign_lane_steps",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    campaignId: uuid("campaign_id").notNull(),
    airfoilId: uuid("airfoil_id").notNull(),
    conditionId: uuid("condition_id").notNull(),
    objective: text("objective").notNull(),
    iteration: integer("iteration").notNull(),
    predictedAlpha: doublePrecision("predicted_alpha").notNull(), // canonical 0.01°
    fitSetId: uuid("fit_set_id")
      .notNull()
      .references(() => polarFitSets.id),
    solvedResultId: uuid("solved_result_id").references(
      (): AnyPgColumn => results.id,
      { onDelete: "set null" },
    ),
    outcome: text("outcome").notNull().default("predicted"), // predicted | solved | superseded | released
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    laneFk: foreignKey({
      columns: [t.campaignId, t.airfoilId, t.conditionId, t.objective],
      foreignColumns: [
        simCampaignLanes.campaignId,
        simCampaignLanes.airfoilId,
        simCampaignLanes.conditionId,
        simCampaignLanes.objective,
      ],
      name: "sim_campaign_lane_steps_lane_fk",
    }).onDelete("cascade"),
    iterationUq: uniqueIndex("sim_campaign_lane_steps_iteration_uq").on(
      t.campaignId,
      t.airfoilId,
      t.conditionId,
      t.objective,
      t.iteration,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 12c. URANS fidelity ladder (migration 0034).
//   sim_urans_verify_queue (pinned contract 4): precalc-accepted points queued
//   for a full-fidelity verification re-solve at the LOWEST scheduler rank.
//   sim_urans_requests (contract 6): admin request-URANS work items scheduled
//   at precalc rank, idempotent per (cell, fidelity); aoaDeg NULL = whole polar.
// ---------------------------------------------------------------------------
export const simUransVerifyQueue = pgTable(
  "sim_urans_verify_queue",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    revisionId: uuid("revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    /** @deprecated Migration 0043 normalizes queue ownership into
     * sim_urans_verify_queue_campaigns plus background_owner. Retained for one
     * expand/contract deployment so an old control plane can coexist while
     * the migration is applied; new code must not read or write it. */
    campaignId: uuid("campaign_id").references(
      (): AnyPgColumn => simCampaigns.id,
      { onDelete: "set null" },
    ),
    /** True when this physical verification obligation also belongs to the
     * independent background catalog lane. Campaign ownership is many-to-many
     * in sim_urans_verify_queue_campaigns. */
    backgroundOwner: boolean("background_owner").notNull().default(false),
    /** Exact currently-authorized execution owner. request_payload carries
     * descriptive provenance only and must never authorize publication. */
    simJobId: uuid("sim_job_id").references(() => simJobs.id, {
      onDelete: "set null",
    }),
    // pending | running | done | disagreed | blocked | cancelled
    state: text("state").notNull().default("pending"),
    precalcResultId: uuid("precalc_result_id")
      .notNull()
      .references((): AnyPgColumn => results.id, { onDelete: "cascade" }),
    /** Exact immutable accepted preliminary generation whose coefficients and
     * evidence this verification owns. A mutable results row is only the
     * natural-cell container and must never be used as the comparison source.
     * NULL is reserved for terminal projections of legacy direct-FULL evidence
     * that never had a preliminary generation; such rows are not runnable. */
    precalcResultAttemptId: uuid("precalc_result_attempt_id"),
    verifyResultId: uuid("verify_result_id").references(
      (): AnyPgColumn => results.id,
      { onDelete: "set null" },
    ),
    deltaCl: doublePrecision("delta_cl"),
    deltaCd: doublePrecision("delta_cd"),
    deltaCm: doublePrecision("delta_cm"),
    /** Physical full-URANS starts consumed by this verification item.
     * Same-case continuations are tracked separately and never consume a
     * fresh-start allowance. */
    freshAttemptCount: integer("fresh_attempt_count").notNull().default(0),
    maxFreshAttempts: integer("max_fresh_attempts").notNull().default(2),
    /** Physical same-case continuation segments completed across all fresh
     * trajectories. Productive trajectories may exceed one segment; repeated
     * measured no-progress is tracked separately. */
    continuationAttemptCount: integer("continuation_attempt_count")
      .notNull()
      .default(0),
    /** Consecutive physical continuation segments whose immutable evidence did
     * not advance monotonically. Reset by meaningful progress or a fresh
     * trajectory; two consecutive misses invoke the bounded fallback/incident
     * path instead of looping unchanged. */
    continuationNoProgressCount: integer("continuation_no_progress_count")
      .notNull()
      .default(0),
    /** Admin-requested budget for a seeded same-case final continuation.
     * NULL uses the controller default. Shared request ownership keeps the
     * largest explicit override so attaching another owner cannot shorten an
     * already-promised physical continuation. */
    continuationBudgetOverrideS: integer("continuation_budget_override_s"),
    /** Latest immutable exact full-fidelity attempt, including rejected
     * evidence that the canonical-result replace guard deliberately did not
     * select over the accepted preliminary result. */
    latestResultAttemptId: uuid("latest_result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    nextSubmitAt: timestamp("next_submit_at", { withTimezone: true }),
    /** Stable machine outcome for scheduling and incident aggregation. */
    lastOutcome: text("last_outcome"),
    lastError: text("last_error"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    precalcAttemptOwnerFk: foreignKey({
      columns: [t.precalcResultAttemptId, t.precalcResultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sim_urans_verify_queue_precalc_attempt_owner_fk",
    }).onDelete("cascade"),
    precalcAttemptRequiredCheck: check(
      "sim_urans_verify_queue_precalc_attempt_required_check",
      sql`${t.precalcResultAttemptId} IS NOT NULL
        OR ${t.state} = 'cancelled'
        OR (
          ${t.state} IN ('done', 'disagreed')
          AND ${t.verifyResultId} IS NOT NULL
        )`,
    ),
    freshAttemptCountCheck: check(
      "sim_urans_verify_queue_fresh_attempt_count_check",
      sql`${t.freshAttemptCount} >= 0`,
    ),
    maxFreshAttemptsCheck: check(
      "sim_urans_verify_queue_max_fresh_attempts_check",
      sql`${t.maxFreshAttempts} >= 1`,
    ),
    continuationAttemptCountCheck: check(
      "sim_urans_verify_queue_continuation_attempt_count_check",
      sql`${t.continuationAttemptCount} >= 0`,
    ),
    continuationNoProgressCountCheck: check(
      "sim_urans_verify_queue_continuation_no_progress_count_check",
      sql`${t.continuationNoProgressCount} >= 0 AND ${t.continuationNoProgressCount} <= ${t.continuationAttemptCount}`,
    ),
    continuationBudgetOverrideCheck: check(
      "sim_urans_verify_queue_continuation_budget_override_check",
      sql`${t.continuationBudgetOverrideS} IS NULL OR ${t.continuationBudgetOverrideS} > 0`,
    ),
    // Retry budget and execution ownership belong to one immutable accepted
    // preliminary generation. A newer accepted attempt in the same natural
    // cell receives an independent ledger instead of inheriting an older
    // generation's blocked/exhausted budget.
    openPrecalcAttemptUq: uniqueIndex(
      "sim_urans_verify_queue_open_precalc_attempt_uq",
    )
      .on(t.precalcResultAttemptId)
      .where(
        sql`${t.precalcResultAttemptId} IS NOT NULL AND ${t.state} IN ('pending', 'running')`,
      ),
    precalcAttemptIdx: index("sim_urans_verify_queue_precalc_attempt_idx").on(
      t.precalcResultAttemptId,
    ),
    simJobUq: uniqueIndex("sim_urans_verify_queue_sim_job_uq")
      .on(t.simJobId)
      .where(sql`${t.simJobId} IS NOT NULL`),
    stateIdx: index("sim_urans_verify_queue_state_idx").on(t.state),
    pendingDueIdx: index("sim_urans_verify_queue_pending_due_idx")
      .on(t.nextSubmitAt, t.createdAt)
      .where(sql`${t.state} = 'pending'`),
    campaignIdx: index("sim_urans_verify_queue_campaign_idx").on(
      t.campaignId,
      t.state,
    ),
  }),
);

/** Many-to-many owners of one global physical verification obligation.
 * Association lifecycle is independent: cancelling one campaign marks only
 * its row cancelled, while shared/background ownership can keep the physical
 * queue item runnable. */
export const simUransVerifyQueueCampaigns = pgTable(
  "sim_urans_verify_queue_campaigns",
  {
    queueId: uuid("queue_id")
      .notNull()
      .references(() => simUransVerifyQueue.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .notNull()
      .references((): AnyPgColumn => simCampaigns.id, { onDelete: "cascade" }),
    // active | cancelled
    state: text("state").notNull().default("active"),
    cancelledAt: timestamp("cancelled_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.queueId, t.campaignId] }),
    stateCheck: check(
      "sim_urans_verify_queue_campaigns_state_check",
      sql`${t.state} IN ('active', 'cancelled')`,
    ),
    campaignStateIdx: index(
      "sim_urans_verify_queue_campaigns_campaign_state_idx",
    ).on(t.campaignId, t.state),
    campaignStateQueueIdx: index(
      "sim_urans_verify_queue_campaigns_campaign_state_queue_idx",
    ).on(t.campaignId, t.state, t.queueId),
    queueStateIdx: index("sim_urans_verify_queue_campaigns_queue_state_idx").on(
      t.queueId,
      t.state,
    ),
  }),
);

export const simUransRequests = pgTable(
  "sim_urans_requests",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    revisionId: uuid("revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    /** NULL = whole polar (every angle of the pinned revision's sweep). */
    aoaDeg: doublePrecision("aoa_deg"),
    // precalc | full (contract 1 request fidelities)
    fidelity: text("fidelity").notNull(),
    // pending | running | done | blocked | cancelled
    state: text("state").notNull().default("pending"),
    simJobId: uuid("sim_job_id").references((): AnyPgColumn => simJobs.id, {
      onDelete: "set null",
    }),
    /** Continuation (migration 0037, amendment C): the rejected results row
     *  whose SAVED engine case state (engine_job_id + engine_case_slug on that
     *  row) this request resumes from. The ladder tick composes
     *  { continue_from: { engine_job_id, case_slug } } into the engine request
     *  and the engine restarts the transient from latestTime, merging
     *  coefficient history. NULL = ordinary fresh-solve request. */
    continueFromResultId: uuid("continue_from_result_id").references(
      (): AnyPgColumn => results.id,
      { onDelete: "set null" },
    ),
    /** Exact immutable attempt resumed by a continuation action. New writes
     * always persist this alongside continueFromResultId; legacy result-only
     * rows remain nullable and must prove an exact retained queue/job link
     * before the controller may reuse them. */
    continueFromResultAttemptId: uuid("continue_from_result_attempt_id"),
    /** Per-job URANS budget override [s]. Continuations bind it to their exact
     * checkpoint; a fresh request may use it only when an immutable
     * point_correction_runs owner records the same value and the sweeper
     * revalidates that owner before submission. NULL = tier default. */
    budgetOverrideS: integer("budget_override_s"),
    /** Exact archive reducer recommendation for a continuation's additional
     * whole-period tail. NULL preserves legacy/source-heuristic continuations
     * and is mandatory for a fresh request. */
    correctiveTailPeriods: integer("corrective_tail_periods"),
    /** Immutable audit provenance for the creator. Never infer current
     * scheduling or cancellation ownership from this value. */
    requestedBy: text("requested_by"),
    /** True when this physical request also has an independent admin/catalog
     * owner. Campaign beneficiaries are stored separately in
     * sim_urans_request_campaigns; requestedBy is creator provenance only. */
    backgroundOwner: boolean("background_owner").notNull().default(false),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    continuationAttemptOwnerFk: foreignKey({
      columns: [t.continueFromResultAttemptId, t.continueFromResultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sim_urans_requests_continuation_attempt_owner_fk",
    }).onDelete("set null"),
    continuationAttemptShapeCheck: check(
      "sim_urans_requests_continuation_attempt_shape_check",
      sql`${t.continueFromResultAttemptId} IS NULL OR ${t.continueFromResultId} IS NOT NULL`,
    ),
    correctiveTailPeriodsCheck: check(
      "sim_urans_tail_periods_ck",
      sql`${t.correctiveTailPeriods} IS NULL OR ${t.correctiveTailPeriods} BETWEEN 1 AND 3`,
    ),
    correctiveTailContinuationCheck: check(
      "sim_urans_tail_continue_ck",
      sql`${t.correctiveTailPeriods} IS NULL OR (
        ${t.continueFromResultId} IS NOT NULL
        AND ${t.continueFromResultAttemptId} IS NOT NULL
      )`,
    ),
    openCellUq: uniqueIndex("sim_urans_requests_open_cell_uq")
      .on(
        t.airfoilId,
        t.revisionId,
        sql`COALESCE(${t.aoaDeg}, 'NaN'::float8)`,
        t.fidelity,
      )
      .where(sql`${t.state} IN ('pending', 'running')`),
    stateIdx: index("sim_urans_requests_state_idx").on(t.state),
    continuationAttemptIdx: index(
      "sim_urans_requests_continuation_attempt_idx",
    ).on(t.continueFromResultAttemptId),
  }),
);

/** Immutable provenance for an operator-created point correction. The source
 * generation, corrected setup revision, exact URANS request, and submitted
 * numeric settings remain navigable from the original unpublished point. */
export const pointCorrectionRuns = pgTable(
  "point_correction_runs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    sourceResultId: uuid("source_result_id")
      .notNull()
      .references((): AnyPgColumn => results.id, { onDelete: "cascade" }),
    sourceResultAttemptId: uuid("source_result_attempt_id").notNull(),
    correctedPresetId: uuid("corrected_preset_id")
      .notNull()
      .references(() => simulationPresets.id, { onDelete: "cascade" }),
    correctedRevisionId: uuid("corrected_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    uransRequestId: uuid("urans_request_id")
      .notNull()
      .references(() => simUransRequests.id, { onDelete: "cascade" }),
    fidelity: text("fidelity").notNull(),
    settingsSha256: text("settings_sha256").notNull(),
    settings: jsonb("settings").$type<Record<string, unknown>>().notNull(),
    requestedBy: text("requested_by"),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    sourceAttemptOwnerFk: foreignKey({
      columns: [t.sourceResultAttemptId, t.sourceResultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "point_correction_runs_source_attempt_owner_fk",
    }).onDelete("cascade"),
    sourceSettingsUq: uniqueIndex(
      "point_correction_runs_source_settings_uq",
    ).on(t.sourceResultAttemptId, t.settingsSha256),
    requestUq: uniqueIndex("point_correction_runs_request_uq").on(
      t.uransRequestId,
    ),
    sourceIdx: index("point_correction_runs_source_idx").on(
      t.sourceResultId,
      t.createdAt,
    ),
    fidelityCheck: check(
      "point_correction_runs_fidelity_check",
      sql`${t.fidelity} IN ('precalc', 'full')`,
    ),
    settingsHashCheck: check(
      "point_correction_runs_settings_hash_check",
      sql`${t.settingsSha256} ~ '^[0-9a-f]{64}$'`,
    ),
  }),
);

/** Many-to-many campaign beneficiaries of one physical request. Automatic
 * continuations/fresh reused-evidence requests are campaign-owned; a covering
 * manual/admin request may also gain associations while retaining its
 * independent owner and global lifecycle. */
export const simUransRequestCampaigns = pgTable(
  "sim_urans_request_campaigns",
  {
    requestId: uuid("request_id")
      .notNull()
      .references(() => simUransRequests.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .notNull()
      .references((): AnyPgColumn => simCampaigns.id, { onDelete: "cascade" }),
    // active | cancelled
    state: text("state").notNull().default("active"),
    cancelledAt: timestamp("cancelled_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.requestId, t.campaignId] }),
    stateCheck: check(
      "sim_urans_request_campaigns_state_check",
      sql`${t.state} IN ('active', 'cancelled')`,
    ),
    campaignStateIdx: index(
      "sim_urans_request_campaigns_campaign_state_idx",
    ).on(t.campaignId, t.state),
    requestStateIdx: index("sim_urans_request_campaigns_request_state_idx").on(
      t.requestId,
      t.state,
    ),
  }),
);

/** Durable request coverage for one global physical final-verification
 * obligation. A whole-polar admin request links to one queue row per angle;
 * an already-existing automatic queue row can be shared without copying the
 * request's independent lifecycle into background_owner. */
export const simUransVerifyQueueRequests = pgTable(
  "sim_urans_verify_queue_requests",
  {
    queueId: uuid("queue_id")
      .notNull()
      .references(() => simUransVerifyQueue.id, { onDelete: "cascade" }),
    requestId: uuid("request_id")
      .notNull()
      .references(() => simUransRequests.id, { onDelete: "cascade" }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.queueId, t.requestId] }),
    requestIdx: index("sim_urans_verify_queue_requests_request_idx").on(
      t.requestId,
    ),
  }),
);

/** Durable answered-submit policy for full-fidelity ladder work. Exactly one
 * physical owner is present: either an explicit full URANS request or an
 * automatic full verification item. These rows never assert that OpenFOAM ran
 * and therefore never substitute for results or result_attempts evidence. */
export const simLadderSubmitRetries = pgTable(
  "sim_ladder_submit_retries",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    uransRequestId: uuid("urans_request_id").references(
      (): AnyPgColumn => simUransRequests.id,
      { onDelete: "cascade" },
    ),
    verifyQueueId: uuid("verify_queue_id").references(
      (): AnyPgColumn => simUransVerifyQueue.id,
      { onDelete: "cascade" },
    ),
    // retry_wait | blocked
    state: text("state").notNull(),
    /** Number of automatic answered-5xx retries consumed (0 or 1). */
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true }),
    latestSimJobId: uuid("latest_sim_job_id").references(
      (): AnyPgColumn => simJobs.id,
      { onDelete: "set null" },
    ),
    lastHttpStatus: integer("last_http_status"),
    lastError: text("last_error").notNull(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    ownerXorCheck: check(
      "sim_ladder_submit_retries_owner_xor_check",
      sql`(${t.uransRequestId} IS NOT NULL) <> (${t.verifyQueueId} IS NOT NULL)`,
    ),
    stateCheck: check(
      "sim_ladder_submit_retries_state_check",
      sql`${t.state} IN ('retry_wait', 'blocked')`,
    ),
    attemptCheck: check(
      "sim_ladder_submit_retries_attempt_check",
      sql`${t.attemptCount} BETWEEN 0 AND 1`,
    ),
    stateShapeCheck: check(
      "sim_ladder_submit_retries_state_shape_check",
      sql`(
        (${t.state} = 'retry_wait' AND ${t.attemptCount} = 1 AND ${t.nextAttemptAt} IS NOT NULL)
        OR (${t.state} = 'blocked' AND ${t.nextAttemptAt} IS NULL)
      )`,
    ),
    requestUq: uniqueIndex("sim_ladder_submit_retries_request_uq")
      .on(t.uransRequestId)
      .where(sql`${t.uransRequestId} IS NOT NULL`),
    verifyUq: uniqueIndex("sim_ladder_submit_retries_verify_uq")
      .on(t.verifyQueueId)
      .where(sql`${t.verifyQueueId} IS NOT NULL`),
    readyIdx: index("sim_ladder_submit_retries_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    latestJobIdx: index("sim_ladder_submit_retries_latest_job_idx").on(
      t.latestSimJobId,
    ),
  }),
);

/** One physical preliminary-URANS obligation per compatible setup cell.
 * Canonical result rows remain immutable evidence; scheduler attempts and
 * terminal unavailable outcomes live here instead of rewriting accepted or
 * needs_urans RANS coefficients into fake failed/queued evidence. */
export const simPrecalcObligations = pgTable(
  "sim_precalc_obligations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    revisionId: uuid("revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    sourceResultId: uuid("source_result_id").references(
      (): AnyPgColumn => results.id,
      { onDelete: "set null" },
    ),
    sourceResultAttemptId: uuid("source_result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    // pending | running | satisfied | blocked | cancelled
    state: text("state").notNull().default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    maxAttempts: integer("max_attempts").notNull().default(2),
    /** One audited extra physical solve may be granted per distinct proven
     * engine/controller correction. Ordinary PRECALC remains bounded to the
     * initial solve plus one corrective solve. Immutable grant history lives
     * in sim_precalc_obligation_remediations. */
    remediationAttemptsGranted: integer("remediation_attempts_granted")
      .notNull()
      .default(0),
    remediationReason: text("remediation_reason"),
    remediationSourceRevision: text("remediation_source_revision"),
    remediationGrantedAt: timestamp("remediation_granted_at", {
      withTimezone: true,
    }),
    submitFailureCount: integer("submit_failure_count").notNull().default(0),
    nextSubmitAt: timestamp("next_submit_at", { withTimezone: true }),
    /** Count of completed physical same-case continuation segments. A
     * continuation-stage infrastructure failure does not advance this count. */
    continuationSegmentCount: integer("continuation_segment_count")
      .notNull()
      .default(0),
    /** Consecutive completed continuation segments that failed to extend the
     * retained simulated-time/period window meaningfully. */
    continuationNoProgressCount: integer("continuation_no_progress_count")
      .notNull()
      .default(0),
    latestSimJobId: uuid("latest_sim_job_id").references(
      (): AnyPgColumn => simJobs.id,
      { onDelete: "set null" },
    ),
    backgroundOwner: boolean("background_owner").notNull().default(false),
    lastOutcome: text("last_outcome"),
    lastError: text("last_error"),
    lastAttemptAt: timestamp("last_attempt_at", { withTimezone: true }),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    sourceAttemptOwnerFk: foreignKey({
      columns: [t.sourceResultAttemptId, t.sourceResultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sim_precalc_obligations_source_attempt_owner_fk",
    }).onDelete("no action"),
    stateCheck: check(
      "sim_precalc_obligations_state_check",
      sql`${t.state} IN ('pending', 'running', 'satisfied', 'blocked', 'cancelled')`,
    ),
    attemptBoundsCheck: check(
      "sim_precalc_obligations_attempt_bounds_check",
      sql`${t.attemptCount} >= 0 AND ${t.remediationAttemptsGranted} >= 0 AND ${t.maxAttempts} = 2 + ${t.remediationAttemptsGranted} AND ${t.attemptCount} <= ${t.maxAttempts}`,
    ),
    remediationShapeCheck: check(
      "sim_precalc_obligations_remediation_shape_check",
      sql`(
        ${t.remediationAttemptsGranted} = 0
        AND ${t.remediationReason} IS NULL
        AND ${t.remediationSourceRevision} IS NULL
        AND ${t.remediationGrantedAt} IS NULL
      ) OR (
        ${t.remediationAttemptsGranted} > 0
        AND btrim(COALESCE(${t.remediationReason}, '')) <> ''
        AND COALESCE(${t.remediationSourceRevision}, '') ~ '^[0-9a-f]{40}$'
        AND ${t.remediationGrantedAt} IS NOT NULL
      )`,
    ),
    submitFailureBoundsCheck: check(
      "sim_precalc_obligations_submit_failure_bounds_check",
      sql`${t.submitFailureCount} >= 0 AND ${t.submitFailureCount} <= 2`,
    ),
    continuationProgressBoundsCheck: check(
      "sim_precalc_obligations_continuation_progress_bounds_check",
      sql`${t.continuationSegmentCount} >= 0 AND ${t.continuationNoProgressCount} >= 0 AND ${t.continuationNoProgressCount} <= ${t.continuationSegmentCount}`,
    ),
    cellUq: unique("sim_precalc_obligations_cell_uq").on(
      t.airfoilId,
      t.revisionId,
      t.aoaDeg,
    ),
    stateIdx: index("sim_precalc_obligations_state_idx").on(
      t.state,
      t.updatedAt,
    ),
    submitDueIdx: index("sim_precalc_obligations_submit_due_idx").on(
      t.state,
      t.nextSubmitAt,
    ),
    latestJobIdx: index("sim_precalc_obligations_latest_job_idx").on(
      t.latestSimJobId,
    ),
    sourceAttemptIdx: index(
      "sim_precalc_obligations_source_result_attempt_idx",
    ).on(t.sourceResultAttemptId),
    meshRecoveryCandidateIdx: index(
      "sim_precalc_obligations_mesh_recovery_candidate_idx",
    )
      .on(t.id)
      .where(
        sql`${t.state} = 'blocked' AND ${t.attemptCount} < ${t.maxAttempts} AND ${t.lastOutcome} = 'deterministic_failure'`,
      ),
  }),
);

/** Immutable evidence that a distinct, source-pinned engine/controller fix
 * granted one additional physical PRECALC attempt. A database trigger accepts
 * a grant only for an exhausted blocked obligation, advances its bound by one,
 * and returns it to pending without rewriting prior attempt evidence. */
export const simPrecalcObligationRemediations = pgTable(
  "sim_precalc_obligation_remediations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    obligationId: uuid("obligation_id")
      .notNull()
      .references(() => simPrecalcObligations.id, { onDelete: "cascade" }),
    sourceRevision: text("source_revision").notNull(),
    reason: text("reason").notNull(),
    grantedAt: timestamp("granted_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
  },
  (t) => ({
    sourceRevisionCheck: check(
      "sim_precalc_obligation_remediations_source_revision_check",
      sql`${t.sourceRevision} ~ '^[0-9a-f]{40}$'`,
    ),
    reasonCheck: check(
      "sim_precalc_obligation_remediations_reason_check",
      sql`btrim(${t.reason}) <> ''`,
    ),
    obligationSourceUq: unique(
      "sim_precalc_obligation_remediations_obligation_source_uq",
    ).on(t.obligationId, t.sourceRevision),
    obligationIdx: index(
      "sim_precalc_obligation_remediations_obligation_idx",
    ).on(t.obligationId, t.grantedAt),
  }),
);

/** Immutable per-engine-submission audit rows for a bounded precalc
 * obligation. Solver-attempt numbers begin with the ordinary initial solve and
 * one correction, then advance only when an immutable, source-pinned engine
 * remediation grant expands that physical budget. Non-CFD
 * infrastructure/setup submissions retain a monotonic audit sequence without
 * consuming that physical budget. */
export const simPrecalcObligationAttempts = pgTable(
  "sim_precalc_obligation_attempts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    obligationId: uuid("obligation_id")
      .notNull()
      .references(() => simPrecalcObligations.id, { onDelete: "cascade" }),
    simJobId: uuid("sim_job_id").references((): AnyPgColumn => simJobs.id, {
      onDelete: "set null",
    }),
    /** Monotonic engine-submission sequence. Infrastructure/setup failures
     * remain immutable audit rows and therefore still need their own sequence
     * even though they do not consume the ordinary two-attempt physical CFD
     * budget or its source-pinned audited remediation allowances. */
    attemptNumber: integer("attempt_number").notNull(),
    /** Physical CFD-attempt ordinal. Null means the submission ended in
     * infrastructure or deterministic setup/mesh work before usable CFD
     * evidence and therefore did not consume the bounded solver budget. */
    solverAttemptNumber: integer("solver_attempt_number"),
    consumesSolverAttempt: boolean("consumes_solver_attempt")
      .notNull()
      .default(true),
    /** Effective engine mesh-recovery strategy used for this immutable
     * submission. Stored here because producing sim_jobs are retention-
     * eligible; default 0 is the honest legacy/pre-capability value. */
    meshRecoveryVersion: integer("mesh_recovery_version").notNull().default(0),
    /** Physical continuation ordinal. NULL for fresh solves and for
     * continuation submissions that never reached physical CFD evidence. */
    continuationSegmentNumber: integer("continuation_segment_number"),
    /** Cross-segment progress evidence copied from the immutable engine
     * payload. These values never replace result evidence; they make bounded
     * continuation policy restart-safe and auditable. */
    progressPeriodsRetained: doublePrecision("progress_periods_retained"),
    progressSimulatedTimeS: doublePrecision("progress_simulated_time_s"),
    progressDriftFrac: doublePrecision("progress_drift_frac"),
    progressStationary: boolean("progress_stationary"),
    continuationProgressed: boolean("continuation_progressed"),
    // submitted | accepted | rejected | failed | cancelled
    state: text("state").notNull().default("submitted"),
    outcome: text("outcome"),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    error: text("error"),
    submittedAt: timestamp("submitted_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    stateCheck: check(
      "sim_precalc_obligation_attempts_state_check",
      sql`${t.state} IN ('submitted', 'accepted', 'rejected', 'failed', 'cancelled')`,
    ),
    numberCheck: check(
      "sim_precalc_obligation_attempts_number_check",
      sql`${t.attemptNumber} > 0`,
    ),
    solverNumberCheck: check(
      "sim_precalc_obligation_attempts_solver_number_check",
      sql`${t.solverAttemptNumber} IS NULL OR ${t.solverAttemptNumber} > 0`,
    ),
    meshRecoveryVersionCheck: check(
      "sim_precalc_obligation_attempts_mesh_recovery_version_check",
      sql`${t.meshRecoveryVersion} >= 0`,
    ),
    continuationSegmentCheck: check(
      "sim_precalc_obligation_attempts_continuation_segment_check",
      sql`${t.continuationSegmentNumber} IS NULL OR ${t.continuationSegmentNumber} > 0`,
    ),
    continuationProgressCheck: check(
      "sim_precalc_obligation_attempts_continuation_progress_check",
      sql`${t.continuationProgressed} IS NULL OR ${t.continuationSegmentNumber} IS NOT NULL`,
    ),
    jobUq: unique("sim_precalc_obligation_attempts_job_uq").on(
      t.obligationId,
      t.simJobId,
    ),
    numberUq: unique("sim_precalc_obligation_attempts_number_uq").on(
      t.obligationId,
      t.attemptNumber,
    ),
    solverNumberUq: uniqueIndex(
      "sim_precalc_obligation_attempts_solver_number_uq",
    )
      .on(t.obligationId, t.solverAttemptNumber)
      .where(sql`${t.solverAttemptNumber} IS NOT NULL`),
    jobIdx: index("sim_precalc_obligation_attempts_job_idx").on(t.simJobId),
    resultAttemptIdx: index(
      "sim_precalc_obligation_attempts_result_attempt_idx",
    ).on(t.resultAttemptId),
  }),
);

/** Many-to-many campaign beneficiaries of one physical preliminary solve. */
export const simPrecalcObligationCampaigns = pgTable(
  "sim_precalc_obligation_campaigns",
  {
    obligationId: uuid("obligation_id")
      .notNull()
      .references(() => simPrecalcObligations.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .notNull()
      .references((): AnyPgColumn => simCampaigns.id, { onDelete: "cascade" }),
    // active | cancelled
    state: text("state").notNull().default("active"),
    cancelledAt: timestamp("cancelled_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.obligationId, t.campaignId] }),
    stateCheck: check(
      "sim_precalc_obligation_campaigns_state_check",
      sql`${t.state} IN ('active', 'cancelled')`,
    ),
    campaignStateIdx: index(
      "sim_precalc_obligation_campaigns_campaign_state_idx",
    ).on(t.campaignId, t.state),
    obligationStateIdx: index(
      "sim_precalc_obligation_campaigns_obligation_state_idx",
    ).on(t.obligationId, t.state),
  }),
);

/** Coverage links let a whole-polar/shared request drain several physical
 * obligations sequentially without declaring the request done after only the
 * first continuation settles. */
export const simPrecalcObligationRequests = pgTable(
  "sim_precalc_obligation_requests",
  {
    obligationId: uuid("obligation_id")
      .notNull()
      .references(() => simPrecalcObligations.id, { onDelete: "cascade" }),
    requestId: uuid("request_id")
      .notNull()
      .references(() => simUransRequests.id, { onDelete: "cascade" }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.obligationId, t.requestId] }),
    requestIdx: index("sim_precalc_obligation_requests_request_idx").on(
      t.requestId,
    ),
  }),
);

/** Durable solver recovery incidents. One row is one immutable recovery
 * occurrence, deduplicated by a controller-generated occurrence key. Current
 * severity/status are operational metadata; solver/result evidence remains in
 * result_attempts and is never copied or rewritten here. */
export const simSolverIncidents = pgTable(
  "sim_solver_incidents",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    stage: text("stage").notNull(), // rans | preliminary | final
    reason: text("reason").notNull(),
    severity: text("severity").notNull(), // warning | critical
    status: text("status").notNull().default("open"), // open | resolved
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "cascade",
    }),
    precalcObligationId: uuid("precalc_obligation_id").references(
      () => simPrecalcObligations.id,
      { onDelete: "cascade" },
    ),
    verifyQueueId: uuid("verify_queue_id").references(
      () => simUransVerifyQueue.id,
      { onDelete: "cascade" },
    ),
    uransRequestId: uuid("urans_request_id").references(
      () => simUransRequests.id,
      { onDelete: "cascade" },
    ),
    solverImplementationId: uuid("solver_implementation_id")
      .notNull()
      .references(() => solverImplementations.id),
    simJobId: uuid("sim_job_id").references((): AnyPgColumn => simJobs.id, {
      onDelete: "set null",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    /** Globally stable event identity, normally stage + physical owner +
     * immutable attempt/job identity. Reconciliation replay cannot double
     * count the same incident. */
    occurrenceKey: text("occurrence_key").notNull(),
    /** Version of the controller/remediation algorithm that observed this
     * occurrence. Recurrence summaries keep versions separate so an operator
     * can tell whether a deployed correction is actually reducing failures. */
    remediationVersion: text("remediation_version").notNull(),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    occurredAt: timestamp("occurred_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    resolvedAt: timestamp("resolved_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    resultAttemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sim_solver_incidents_result_attempt_owner_fk",
    }),
    ownerXorCheck: check(
      "sim_solver_incidents_owner_xor_check",
      sql`num_nonnulls(${t.resultId}, ${t.precalcObligationId}, ${t.verifyQueueId}, ${t.uransRequestId}) = 1`,
    ),
    stageCheck: check(
      "sim_solver_incidents_stage_check",
      sql`${t.stage} IN ('rans', 'preliminary', 'final')`,
    ),
    severityCheck: check(
      "sim_solver_incidents_severity_check",
      sql`${t.severity} IN ('warning', 'critical')`,
    ),
    statusCheck: check(
      "sim_solver_incidents_status_check",
      sql`${t.status} IN ('open', 'resolved')`,
    ),
    statusShapeCheck: check(
      "sim_solver_incidents_status_shape_check",
      sql`(${t.status} = 'open' AND ${t.resolvedAt} IS NULL) OR (${t.status} = 'resolved' AND ${t.resolvedAt} IS NOT NULL)`,
    ),
    reasonCheck: check(
      "sim_solver_incidents_reason_check",
      sql`btrim(${t.reason}) <> ''`,
    ),
    occurrenceKeyCheck: check(
      "sim_solver_incidents_occurrence_key_check",
      sql`btrim(${t.occurrenceKey}) <> ''`,
    ),
    remediationVersionCheck: check(
      "sim_solver_incidents_remediation_version_check",
      sql`btrim(${t.remediationVersion}) <> ''`,
    ),
    occurrenceUq: uniqueIndex("sim_solver_incidents_occurrence_uq").on(
      t.occurrenceKey,
    ),
    aggregateIdx: index("sim_solver_incidents_aggregate_idx").on(
      t.stage,
      t.reason,
      t.solverImplementationId,
      t.remediationVersion,
      t.occurredAt,
    ),
    openIdx: index("sim_solver_incidents_open_idx")
      .on(t.severity, t.occurredAt)
      .where(sql`${t.status} = 'open'`),
    resultOwnerIdx: index("sim_solver_incidents_result_owner_idx").on(
      t.resultId,
      t.status,
    ),
    precalcOwnerIdx: index("sim_solver_incidents_precalc_owner_idx").on(
      t.precalcObligationId,
      t.status,
    ),
    verifyOwnerIdx: index("sim_solver_incidents_verify_owner_idx").on(
      t.verifyQueueId,
      t.status,
    ),
    requestOwnerIdx: index("sim_solver_incidents_request_owner_idx").on(
      t.uransRequestId,
      t.status,
    ),
  }),
);

/** Campaign beneficiaries of one physical incident. Historical associations
 * remain after a campaign pauses/completes so campaign-level recurrence
 * reports conserve the incidents that occurred while it owned the work. */
export const simSolverIncidentCampaigns = pgTable(
  "sim_solver_incident_campaigns",
  {
    incidentId: uuid("incident_id")
      .notNull()
      .references(() => simSolverIncidents.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .notNull()
      .references((): AnyPgColumn => simCampaigns.id, { onDelete: "cascade" }),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.incidentId, t.campaignId] }),
    campaignIdx: index("sim_solver_incident_campaigns_campaign_idx").on(
      t.campaignId,
      t.incidentId,
    ),
  }),
);

/** Immutable, idempotent provenance for a conditional whole-polar promotion.
 * Mutable execution state remains in the shared physical obligations; this row
 * records why one exact RANS job/condition widened to its pinned polar scope. */
export const simRansPolarPromotions = pgTable(
  "sim_rans_polar_promotions",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    parentJobId: uuid("parent_job_id")
      .notNull()
      .references((): AnyPgColumn => simJobs.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    revisionId: uuid("revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    conditionId: uuid("condition_id").references(
      (): AnyPgColumn => simCampaignConditions.id,
      { onDelete: "set null" },
    ),
    ownerKind: text("owner_kind").notNull(),
    campaignId: uuid("campaign_id").references(
      (): AnyPgColumn => simCampaigns.id,
      { onDelete: "cascade" },
    ),
    syncPromiseId: uuid("sync_promise_id").references(
      (): AnyPgColumn => syncSweepPromises.id,
      { onDelete: "cascade" },
    ),
    triggerResultAttemptId: uuid("trigger_result_attempt_id")
      .notNull()
      .references((): AnyPgColumn => resultAttempts.id, {
        onDelete: "cascade",
      }),
    triggerAoaDeg: doublePrecision("trigger_aoa_deg").notNull(),
    failureDisposition: text("failure_disposition").notNull(),
    requestOrigin: text("request_origin").notNull(),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    triggerUq: unique("sim_rans_polar_promotions_trigger_uq").on(
      t.triggerResultAttemptId,
    ),
    parentRevisionUq: unique("sim_rans_polar_promotions_parent_revision_uq").on(
      t.parentJobId,
      t.revisionId,
    ),
    triggerRangeCheck: check(
      "sim_rans_polar_promotions_trigger_range_check",
      sql`${t.triggerAoaDeg} >= 0 AND ${t.triggerAoaDeg} <= 5`,
    ),
    dispositionCheck: check(
      "sim_rans_polar_promotions_disposition_check",
      sql`${t.failureDisposition} = 'hard_solver'`,
    ),
    originCheck: check(
      "sim_rans_polar_promotions_origin_check",
      sql`${t.requestOrigin} = 'continuous-polar'`,
    ),
    ownerKindCheck: check(
      "sim_rans_polar_promotions_owner_kind_check",
      sql`${t.ownerKind} IN ('campaign', 'background', 'sync_promise')`,
    ),
    ownerShapeCheck: check(
      "sim_rans_polar_promotions_owner_shape_check",
      sql`(
        (${t.ownerKind} = 'campaign' AND ${t.campaignId} IS NOT NULL AND ${t.syncPromiseId} IS NULL)
        OR (${t.ownerKind} = 'background' AND ${t.campaignId} IS NULL AND ${t.syncPromiseId} IS NULL)
        OR (${t.ownerKind} = 'sync_promise' AND ${t.campaignId} IS NULL AND ${t.syncPromiseId} IS NOT NULL)
      )`,
    ),
    parentIdx: index("sim_rans_polar_promotions_parent_idx").on(t.parentJobId),
    revisionIdx: index("sim_rans_polar_promotions_revision_idx").on(
      t.airfoilId,
      t.revisionId,
    ),
    campaignIdx: index("sim_rans_polar_promotions_campaign_idx").on(
      t.campaignId,
    ),
    syncPromiseIdx: index("sim_rans_polar_promotions_sync_promise_idx").on(
      t.syncPromiseId,
    ),
  }),
);

/** Exact full-polar coverage of one promotion. The obligation link makes the
 * recovery path independent of in-memory retry planning and safe across a
 * process death between promotion commit and child composition. */
export const simRansPolarPromotionPoints = pgTable(
  "sim_rans_polar_promotion_points",
  {
    promotionId: uuid("promotion_id")
      .notNull()
      .references(() => simRansPolarPromotions.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    obligationId: uuid("obligation_id")
      .notNull()
      .references(() => simPrecalcObligations.id, { onDelete: "cascade" }),
    intentionallyOmittedByRans: boolean("intentionally_omitted_by_rans")
      .notNull()
      .default(false),
    createdAt: ts().notNull().defaultNow(),
  },
  (t) => ({
    pk: primaryKey({ columns: [t.promotionId, t.aoaDeg] }),
    promotionObligationUq: unique(
      "sim_rans_polar_promotion_points_promotion_obligation_uq",
    ).on(t.promotionId, t.obligationId),
    obligationIdx: index("sim_rans_polar_promotion_points_obligation_idx").on(
      t.obligationId,
    ),
  }),
);

// ---------------------------------------------------------------------------
// 13. Cross-instance sync — settings, permissions, external scheduling leases,
//     and reviewable import conflicts. Promises are scheduling metadata only;
//     real solver evidence still lands in results/result_attempts/artifacts.
// ---------------------------------------------------------------------------
export const syncApiSettings = pgTable("sync_api_settings", {
  id: integer("id").primaryKey().default(1),
  enabled: boolean("enabled").notNull().default(false),
  instanceId: uuid("instance_id").notNull().defaultRandom(),
  instanceName: text("instance_name").notNull().default("XFoilFOAM instance"),
  publicEndpointOverride: text("public_endpoint_override"),
  secret: text("secret").notNull().default(""),
  defaultPromiseTtlHours: integer("default_promise_ttl_hours")
    .notNull()
    .default(72),
  upstreamBaseUrl: text("upstream_base_url"),
  upstreamSecret: text("upstream_secret").notNull().default(""),
  syncMode: syncModeEnum("sync_mode").notNull().default("full"),
  remoteSolverEnabled: boolean("remote_solver_enabled")
    .notNull()
    .default(false),
  remoteSolverCpuBudget: integer("remote_solver_cpu_budget")
    .notNull()
    .default(1),
  /** Internal maintenance fence. This pauses new remote transfer/outbox passes
   * without disabling the solver, cancelling promises, or changing CPU
   * admission. An already-running transfer finishes under its existing exact
   * claim; the maintenance workflow waits for that claim before stopping the
   * writer. */
  remoteSolverTransferPaused: boolean("remote_solver_transfer_paused")
    .notNull()
    .default(false),
  remoteSolverClaimSize: integer("remote_solver_claim_size")
    .notNull()
    .default(36),
  remoteSolverHeartbeatIntervalSeconds: integer(
    "remote_solver_heartbeat_interval_seconds",
  )
    .notNull()
    .default(60),
  remoteSolverRegisteredId: uuid("remote_solver_registered_id"),
  /** Per-solver credential returned once by the authoritative hub. It is a
   * server-side secret and must never be serialized by an admin/public read
   * model. The shared sync secret is bootstrap authority only. */
  remoteSolverAuthToken: text("remote_solver_auth_token").notNull().default(""),
  remoteSolverLastSyncAt: timestamp("remote_solver_last_sync_at", {
    withTimezone: true,
  }),
  remoteSolverLastPromiseAt: timestamp("remote_solver_last_promise_at", {
    withTimezone: true,
  }),
  remoteSolverLastPushAt: timestamp("remote_solver_last_push_at", {
    withTimezone: true,
  }),
  remoteSolverLastStatus: remoteSolverStatusEnum("remote_solver_last_status")
    .notNull()
    .default("disabled"),
  remoteSolverLastError: text("remote_solver_last_error"),
  createdAt: ts().notNull().defaultNow(),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

export const syncApiPermissions = pgTable("sync_api_permissions", {
  dataType: syncDataTypeEnum("data_type").primaryKey(),
  canFetch: boolean("can_fetch").notNull().default(false),
  canPush: boolean("can_push").notNull().default(false),
  updatedAt: ts()
    .notNull()
    .defaultNow()
    .$onUpdate(() => new Date()),
});

export const syncSweepPromises = pgTable(
  "sync_sweep_promises",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    sourceInstanceId: text("source_instance_id"),
    sourceInstanceName: text("source_instance_name"),
    sourceBaseUrl: text("source_base_url"),
    registeredSolverId: uuid("registered_solver_id").references(
      (): AnyPgColumn => registeredRemoteSolvers.id,
      { onDelete: "restrict" },
    ),
    status: syncPromiseStatusEnum("status").notNull().default("active"),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    aoaCount: integer("aoa_count").notNull().default(0),
    expiresAt: ts().notNull(),
    fulfilledAt: ts(),
    cancelledAt: ts(),
    expiredAt: ts(),
    lastHeartbeatAt: ts(),
    requestPayload: jsonb("request_payload").$type<Record<string, unknown>>(),
    responsePayload: jsonb("response_payload").$type<Record<string, unknown>>(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    statusIdx: index("sync_sweep_promises_status_idx").on(t.status),
    textIdentityIdx: index("sync_sweep_promises_text_identity_idx").on(sql`(${t.id}::text)`),
    expiresIdx: index("sync_sweep_promises_expires_idx").on(t.expiresAt),
    scopeIdx: index("sync_sweep_promises_scope_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
    ),
    solverStatusIdx: index("sync_sweep_promises_solver_status_idx").on(
      t.registeredSolverId,
      t.status,
      t.expiresAt,
    ),
  }),
);

export const syncSweepPromisePoints = pgTable(
  "sync_sweep_promise_points",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    promiseId: uuid("promise_id")
      .notNull()
      .references(() => syncSweepPromises.id, { onDelete: "cascade" }),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    simulationPresetRevisionId: uuid("simulation_preset_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    status: syncPromiseStatusEnum("status").notNull().default("active"),
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "set null",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sync_sweep_promise_points_attempt_owner_fk",
    }).onDelete("no action"),
    promiseIdx: index("sync_sweep_promise_points_promise_idx").on(t.promiseId),
    statusIdx: index("sync_sweep_promise_points_status_idx").on(t.status),
    attemptIdx: index("sync_sweep_promise_points_attempt_idx").on(
      t.resultAttemptId,
    ),
    scopeIdx: index("sync_sweep_promise_points_scope_idx").on(
      t.airfoilId,
      t.simulationPresetRevisionId,
      t.aoaDeg,
    ),
    activePointUq: uniqueIndex("sync_sweep_promise_points_active_uq")
      .on(t.airfoilId, t.simulationPresetRevisionId, t.aoaDeg)
      .where(sql`${t.status} = 'active'`),
  }),
);

export const syncImportConflicts = pgTable(
  "sync_import_conflicts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    dataType: syncDataTypeEnum("data_type").notNull(),
    naturalKey: text("natural_key").notNull(),
    sourceInstanceId: text("source_instance_id"),
    sourceInstanceName: text("source_instance_name"),
    fingerprint: text("fingerprint"),
    status: syncImportConflictStatusEnum("status").notNull().default("pending"),
    incomingPayload: jsonb("incoming_payload")
      .$type<Record<string, unknown>>()
      .notNull(),
    localSnapshot: jsonb("local_snapshot").$type<Record<string, unknown>>(),
    artifactManifest:
      jsonb("artifact_manifest").$type<Record<string, unknown>>(),
    resolutionNote: text("resolution_note"),
    resolvedAt: ts(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    statusIdx: index("sync_import_conflicts_status_idx").on(t.status),
    naturalKeyIdx: index("sync_import_conflicts_natural_key_idx").on(
      t.dataType,
      t.naturalKey,
    ),
    pendingFingerprintUq: uniqueIndex(
      "sync_import_conflicts_pending_fingerprint_uq",
    )
      .on(t.fingerprint)
      .where(sql`${t.status} = 'pending' AND ${t.fingerprint} IS NOT NULL`),
  }),
);

/** Leased process-independent byte reservations for sync-import staging. */
export const syncUploadCapacityReservations = pgTable(
  "sync_upload_capacity_reservations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    token: uuid("token").notNull(),
    reservedBytes: bigint("reserved_bytes", { mode: "number" }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    bytesCheck: check(
      "sync_upload_capacity_reservations_bytes_check",
      sql`${t.reservedBytes} > 0`,
    ),
    expiryIdx: index("sync_upload_capacity_reservations_expiry_idx").on(
      t.expiresAt,
    ),
    tokenUq: uniqueIndex("sync_upload_capacity_reservations_token_uq").on(
      t.token,
    ),
  }),
);

/** Durable execution/delivery state for evidence pushed by a remote solver.
 * This is deliberately separate from immutable result/attempt rows and from
 * sim_jobs.request_payload. One promise+result row follows the current attempt
 * generation; result_id NULL rows terminally account for empty/superseded
 * jobs so old history cannot starve current delivery discovery. */
export const syncRemoteResultDeliveries = pgTable(
  "sync_remote_result_deliveries",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    promiseId: uuid("promise_id")
      .notNull()
      .references(() => syncSweepPromises.id, { onDelete: "restrict" }),
    simJobId: uuid("sim_job_id")
      .notNull()
      .references((): AnyPgColumn => simJobs.id, { onDelete: "cascade" }),
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "cascade",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "cascade" },
    ),
    aoaDeg: doublePrecision("aoa_deg"),
    generationKey: text("generation_key").notNull(),
    state: text("state").notNull().default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    claimToken: uuid("claim_token"),
    claimedAt: timestamp("claimed_at", { withTimezone: true }),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    lastHttpStatus: integer("last_http_status"),
    lastError: text("last_error"),
    remoteConflictIds: jsonb("remote_conflict_ids")
      .$type<string[]>()
      .notNull()
      .default(sql`'[]'::jsonb`),
    deliveredAt: timestamp("delivered_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sync_remote_result_deliveries_attempt_owner_fk",
    }).onDelete("cascade"),
    resultUq: uniqueIndex("sync_remote_result_deliveries_result_uq")
      .on(t.promiseId, t.resultId)
      .where(sql`${t.resultId} IS NOT NULL`),
    emptyJobUq: uniqueIndex("sync_remote_result_deliveries_empty_job_uq")
      .on(t.promiseId, t.simJobId)
      .where(sql`${t.resultId} IS NULL`),
    readyIdx: index("sync_remote_result_deliveries_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
    jobIdx: index("sync_remote_result_deliveries_job_idx").on(
      t.simJobId,
      t.state,
    ),
    attemptIdx: index("sync_remote_result_deliveries_result_attempt_idx").on(
      t.resultAttemptId,
    ),
    shapeCheck: check(
      "sync_remote_result_deliveries_shape_check",
      sql`(
        (${t.resultId} IS NULL AND ${t.resultAttemptId} IS NULL AND ${t.aoaDeg} IS NULL)
        OR (${t.resultId} IS NOT NULL AND ${t.resultAttemptId} IS NOT NULL AND ${t.aoaDeg} IS NOT NULL)
      )`,
    ),
    stateCheck: check(
      "sync_remote_result_deliveries_state_check",
      sql`${t.state} IN ('pending', 'pushing', 'retry_wait', 'delivered', 'blocked', 'superseded')`,
    ),
    attemptCheck: check(
      "sync_remote_result_deliveries_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    claimShapeCheck: check(
      "sync_remote_result_deliveries_claim_shape_check",
      sql`(
        (${t.state} = 'pushing' AND ${t.claimToken} IS NOT NULL AND ${t.claimExpiresAt} IS NOT NULL)
        OR (${t.state} <> 'pushing' AND ${t.claimToken} IS NULL AND ${t.claimExpiresAt} IS NULL)
      )`,
    ),
  }),
);

/** Append-only, solver-token-authenticated hub receipt for one exact remote
 * result-attempt generation. Delivery rows can advance to later generations,
 * so the signed bind/fulfillment proof and local-reclaim lifecycle live in a
 * separate immutable-identity ledger. */
export const syncRemoteHubBindingReceipts = pgTable(
  "sync_remote_hub_binding_receipts",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    deliveryId: uuid("delivery_id")
      .notNull()
      .references(() => syncRemoteResultDeliveries.id, {
        onDelete: "restrict",
      }),
    promiseId: uuid("promise_id")
      .notNull()
      .references(() => syncSweepPromises.id, { onDelete: "restrict" }),
    simJobId: uuid("sim_job_id")
      .notNull()
      .references((): AnyPgColumn => simJobs.id, { onDelete: "restrict" }),
    resultId: uuid("result_id")
      .notNull()
      .references((): AnyPgColumn => results.id, { onDelete: "restrict" }),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references((): AnyPgColumn => resultAttempts.id, {
        onDelete: "restrict",
      }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    brokeredUploadId: uuid("brokered_upload_id").notNull(),
    receiptCanonical: text("receipt_canonical").notNull(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    receiptHmac: text("receipt_hmac").notNull(),
    receivedAt: timestamp("received_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    reclaimState: text("reclaim_state").notNull().default("pending"),
    reclaimAttemptCount: integer("reclaim_attempt_count").notNull().default(0),
    reclaimNextAttemptAt: timestamp("reclaim_next_attempt_at", {
      withTimezone: true,
    })
      .notNull()
      .defaultNow(),
    reclaimClaimToken: uuid("reclaim_claim_token"),
    reclaimClaimExpiresAt: timestamp("reclaim_claim_expires_at", {
      withTimezone: true,
    }),
    reclaimedAt: timestamp("reclaimed_at", { withTimezone: true }),
    reclaimedBytes: bigint("reclaimed_bytes", { mode: "number" }),
    reclaimLastError: text("reclaim_last_error"),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sync_remote_hub_binding_receipts_attempt_owner_fk",
    }).onDelete("restrict"),
    attemptUq: uniqueIndex("sync_remote_hub_binding_receipts_attempt_uq").on(
      t.promiseId,
      t.resultAttemptId,
    ),
    uploadUq: uniqueIndex("sync_remote_hub_binding_receipts_upload_uq").on(
      t.brokeredUploadId,
    ),
    reclaimReadyIdx: index(
      "sync_remote_hub_binding_receipts_reclaim_ready_idx",
    ).on(t.reclaimState, t.reclaimNextAttemptAt),
    deliveryIdx: index("sync_remote_hub_binding_receipts_delivery_idx").on(
      t.deliveryId,
      t.receivedAt,
    ),
    shapeCheck: check(
      "sync_remote_hub_binding_receipts_shape_check",
      sql`
        btrim(${t.receiptCanonical}) <> ''
        AND ${t.receiptCanonical}::jsonb = ${t.receipt}
        AND jsonb_typeof(${t.receipt}) = 'object'
        AND ${t.receiptHmac} ~ '^[0-9a-f]{64}$'
        AND ${t.receipt} ->> 'schemaVersion' = '1'
        AND ${t.receipt} ->> 'kind' = 'hub-canonical-evidence-binding'
        AND ${t.receipt} ->> 'promiseId' = ${t.promiseId}::text
        AND ${t.receipt} ->> 'remoteResultId' = ${t.resultId}::text
        AND ${t.receipt} ->> 'remoteResultAttemptId' = ${t.resultAttemptId}::text
        AND ${t.receipt} ->> 'brokeredUploadId' = ${t.brokeredUploadId}::text
        AND (${t.receipt} ->> 'aoaDeg')::double precision = ${t.aoaDeg}
        AND ${t.receipt} ->> 'bindingState' = 'bound'
        AND ${t.receipt} ->> 'promisePointState' = 'fulfilled'
      `,
    ),
    reclaimStateCheck: check(
      "sync_remote_hub_binding_receipts_reclaim_state_check",
      sql`${t.reclaimState} IN ('pending', 'claiming', 'reclaimed') AND ${t.reclaimAttemptCount} >= 0 AND (${t.reclaimedBytes} IS NULL OR ${t.reclaimedBytes} >= 0)`,
    ),
    reclaimClaimCheck: check(
      "sync_remote_hub_binding_receipts_reclaim_claim_check",
      sql`(
        (${t.reclaimState} = 'claiming' AND ${t.reclaimClaimToken} IS NOT NULL AND ${t.reclaimClaimExpiresAt} IS NOT NULL)
        OR (${t.reclaimState} <> 'claiming' AND ${t.reclaimClaimToken} IS NULL AND ${t.reclaimClaimExpiresAt} IS NULL)
      )`,
    ),
    reclaimedCheck: check(
      "sync_remote_hub_binding_receipts_reclaimed_check",
      sql`(
        (${t.reclaimState} = 'reclaimed' AND ${t.reclaimedAt} IS NOT NULL AND ${t.reclaimedBytes} IS NOT NULL)
        OR (${t.reclaimState} <> 'reclaimed' AND ${t.reclaimedAt} IS NULL AND ${t.reclaimedBytes} IS NULL)
      )`,
    ),
  }),
);

/** Durable, idempotent upstream lease release after local terminal failure. */
export const syncRemotePromiseCancellations = pgTable(
  "sync_remote_promise_cancellations",
  {
    promiseId: uuid("promise_id").primaryKey(),
    state: text("state").notNull().default("pending"),
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    lastHttpStatus: integer("last_http_status"),
    lastError: text("last_error"),
    deliveredAt: timestamp("delivered_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    promiseFk: foreignKey({
      columns: [t.promiseId],
      foreignColumns: [syncSweepPromises.id],
      name: "sync_remote_promise_cancellations_promise_fk",
    }).onDelete("no action"),
    stateCheck: check(
      "sync_remote_promise_cancellations_state_check",
      sql`${t.state} IN ('pending', 'retry_wait', 'delivered')`,
    ),
    attemptCheck: check(
      "sync_remote_promise_cancellations_attempt_check",
      sql`${t.attemptCount} >= 0`,
    ),
    readyIdx: index("sync_remote_promise_cancellations_ready_idx").on(
      t.state,
      t.nextAttemptAt,
    ),
  }),
);

export const registeredRemoteSolvers = pgTable(
  "registered_remote_solvers",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    instanceId: text("instance_id").notNull(),
    instanceName: text("instance_name").notNull(),
    publicEndpoint: text("public_endpoint"),
    localEndpoint: text("local_endpoint"),
    cpuCapacity: integer("cpu_capacity").notNull().default(0),
    cpuBudget: integer("cpu_budget").notNull().default(0),
    buildVersion: text("build_version"),
    authTokenHash: text("auth_token_hash"),
    credentialVersion: integer("credential_version").notNull().default(0),
    revokedAt: timestamp("revoked_at", { withTimezone: true }),
    status: remoteSolverStatusEnum("status").notNull().default("idle"),
    lastHeartbeatAt: timestamp("last_heartbeat_at", { withTimezone: true }),
    activePromiseCount: integer("active_promise_count").notNull().default(0),
    /** Admin-owned lease cap. Heartbeats may report telemetry but never edit
     * this policy value. */
    maxActivePolarPromises: integer("max_active_polar_promises")
      .notNull()
      .default(1),
    activeAoaCount: integer("active_aoa_count").notNull().default(0),
    solvedCount: integer("solved_count").notNull().default(0),
    pushedCount: integer("pushed_count").notNull().default(0),
    recentError: text("recent_error"),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    instanceUq: uniqueIndex("registered_remote_solvers_instance_uq").on(
      t.instanceId,
    ),
    statusIdx: index("registered_remote_solvers_status_idx").on(t.status),
    heartbeatIdx: index("registered_remote_solvers_heartbeat_idx").on(
      t.lastHeartbeatAt,
    ),
    authTokenHashCheck: check(
      "registered_remote_solvers_auth_token_hash_check",
      sql`${t.authTokenHash} IS NULL OR ${t.authTokenHash} ~ '^[0-9a-f]{64}$'`,
    ),
    credentialVersionCheck: check(
      "registered_remote_solvers_credential_version_check",
      sql`${t.credentialVersion} >= 0`,
    ),
    maxActivePolarPromisesCheck: check(
      "registered_remote_solvers_max_active_polar_promises_check",
      sql`${t.maxActivePolarPromises} BETWEEN 0 AND 1024`,
    ),
  }),
);

/** One hub-authorized, exact-attempt GCS upload capability. The resumable URL
 * is deliberately server-side state; it is returned only to the owning
 * registered solver and never appears in admin/public payloads. Canonical
 * evidence ownership is established only after independent generation-pinned
 * verification and the exact artifact association bind in one transaction. */
export const syncBrokeredEvidenceUploads = pgTable(
  "sync_brokered_evidence_uploads",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    idempotencyKey: uuid("idempotency_key").notNull(),
    promiseId: uuid("promise_id")
      .notNull()
      .references(() => syncSweepPromises.id, { onDelete: "restrict" }),
    promisePointId: uuid("promise_point_id")
      .notNull()
      .references(() => syncSweepPromisePoints.id, { onDelete: "restrict" }),
    solverId: uuid("solver_id")
      .notNull()
      .references(() => registeredRemoteSolvers.id, { onDelete: "restrict" }),
    sourceInstanceId: text("source_instance_id").notNull(),
    remoteResultId: uuid("remote_result_id").notNull(),
    remoteResultAttemptId: uuid("remote_result_attempt_id").notNull(),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    engineJobId: text("engine_job_id").notNull(),
    engineCaseSlug: text("engine_case_slug"),
    /** Immutable object namespace. GCS generations are unique only within one
     * bucket, so bucket is part of the evidence identity. */
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    storedSha256: text("stored_sha256").notNull(),
    storedByteSize: bigint("stored_byte_size", { mode: "number" }).notNull(),
    tarSha256: text("tar_sha256").notNull(),
    tarByteSize: bigint("tar_byte_size", { mode: "number" }).notNull(),
    manifestSha256: text("manifest_sha256").notNull(),
    manifestByteSize: bigint("manifest_byte_size", {
      mode: "number",
    }).notNull(),
    zstdLevel: integer("zstd_level").notNull(),
    bundledFileCount: integer("bundled_file_count").notNull(),
    state: text("state").notNull().default("requested"),
    attemptCount: integer("attempt_count").notNull().default(0),
    claimToken: uuid("claim_token"),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    uploadUrl: text("upload_url"),
    uploadExpiresAt: timestamp("upload_expires_at", { withTimezone: true }),
    sessionCancellationAcknowledgedAt: timestamp(
      "session_cancellation_acknowledged_at",
      { withTimezone: true },
    ),
    generation: text("generation"),
    crc32c: text("crc32c"),
    verifiedAt: timestamp("verified_at", { withTimezone: true }),
    lastError: text("last_error"),
    canonicalResultId: uuid("canonical_result_id").references(
      (): AnyPgColumn => results.id,
      { onDelete: "restrict" },
    ),
    canonicalResultAttemptId: uuid("canonical_result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "restrict" },
    ),
    canonicalArtifactId: uuid("canonical_artifact_id").references(
      (): AnyPgColumn => solverEvidenceArtifacts.id,
      { onDelete: "restrict" },
    ),
    boundAt: timestamp("bound_at", { withTimezone: true }),
    revokedAt: timestamp("revoked_at", { withTimezone: true }),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    idempotencyUq: uniqueIndex(
      "sync_brokered_evidence_uploads_idempotency_uq",
    ).on(t.solverId, t.idempotencyKey),
    attemptUq: uniqueIndex("sync_brokered_evidence_uploads_attempt_uq").on(
      t.promiseId,
      t.solverId,
      t.remoteResultAttemptId,
    ),
    canonicalArtifactUq: uniqueIndex(
      "sync_brokered_evidence_uploads_canonical_artifact_uq",
    )
      .on(t.canonicalArtifactId)
      .where(sql`${t.canonicalArtifactId} IS NOT NULL`),
    stateIdx: index("sync_brokered_evidence_uploads_state_idx").on(
      t.state,
      t.uploadExpiresAt,
    ),
    promiseIdx: index("sync_brokered_evidence_uploads_promise_idx").on(
      t.promiseId,
      t.promisePointId,
    ),
    canonicalAttemptOwnerFk: foreignKey({
      columns: [t.canonicalResultAttemptId, t.canonicalResultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "sync_brokered_evidence_uploads_canonical_attempt_owner_fk",
    }).onDelete("restrict"),
    hashCheck: check(
      "sync_brokered_evidence_uploads_hash_check",
      sql`${t.storedSha256} ~ '^[0-9a-f]{64}$' AND ${t.tarSha256} ~ '^[0-9a-f]{64}$' AND ${t.manifestSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    sizeCheck: check(
      "sync_brokered_evidence_uploads_size_check",
      sql`${t.storedByteSize} > 0 AND ${t.tarByteSize} > 0 AND ${t.manifestByteSize} > 0 AND ${t.bundledFileCount} > 0 AND ${t.zstdLevel} BETWEEN 1 AND 22`,
    ),
    stateCheck: check(
      "sync_brokered_evidence_uploads_state_check",
      sql`${t.state} IN ('requested', 'issuing', 'issued', 'verifying', 'verified', 'bound', 'failed', 'revoked', 'expired')`,
    ),
    claimShapeCheck: check(
      "sync_brokered_evidence_uploads_claim_shape_check",
      sql`(
        (${t.state} IN ('issuing', 'verifying') AND ${t.claimToken} IS NOT NULL AND ${t.claimExpiresAt} IS NOT NULL)
        OR (${t.state} NOT IN ('issuing', 'verifying') AND ${t.claimToken} IS NULL AND ${t.claimExpiresAt} IS NULL)
      )`,
    ),
    issuedShapeCheck: check(
      "sync_brokered_evidence_uploads_issued_shape_check",
      sql`(${t.state} NOT IN ('issued', 'verifying') OR (${t.uploadUrl} IS NOT NULL AND ${t.uploadExpiresAt} IS NOT NULL))`,
    ),
    verifiedShapeCheck: check(
      "sync_brokered_evidence_uploads_verified_shape_check",
      sql`(${t.state} NOT IN ('verified', 'bound') OR (${t.generation} IS NOT NULL AND ${t.crc32c} IS NOT NULL AND ${t.verifiedAt} IS NOT NULL))`,
    ),
    remoteIdentityCheck: check(
      "sync_brokered_evidence_uploads_remote_identity_check",
      sql`(
        CASE
          WHEN ${t.generation} IS NULL THEN TRUE
          WHEN ${t.generation} ~ '^[1-9][0-9]{0,19}$'
            THEN ${t.generation}::numeric <= 18446744073709551615
          ELSE FALSE
        END
        AND (${t.crc32c} IS NULL OR ${t.crc32c} ~ '^[A-Za-z0-9+/]{6}==$')
      )`,
    ),
    boundShapeCheck: check(
      "sync_brokered_evidence_uploads_bound_shape_check",
      sql`(
        (${t.state} = 'bound' AND ${t.canonicalResultId} IS NOT NULL AND ${t.canonicalResultAttemptId} IS NOT NULL AND ${t.canonicalArtifactId} IS NOT NULL AND ${t.boundAt} IS NOT NULL)
        OR (${t.state} <> 'bound' AND ${t.canonicalResultId} IS NULL AND ${t.canonicalResultAttemptId} IS NULL AND ${t.canonicalArtifactId} IS NULL AND ${t.boundAt} IS NULL)
      )`,
    ),
  }),
);

export const remoteAssetReferences = pgTable(
  "remote_asset_references",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    localKind: text("local_kind").notNull(),
    localRowId: uuid("local_row_id"),
    localStorageKey: text("local_storage_key").notNull(),
    resultId: uuid("result_id").references((): AnyPgColumn => results.id, {
      onDelete: "cascade",
    }),
    resultAttemptId: uuid("result_attempt_id").references(
      (): AnyPgColumn => resultAttempts.id,
      { onDelete: "set null" },
    ),
    sourceInstanceId: text("source_instance_id"),
    sourceInstanceName: text("source_instance_name"),
    remoteResultId: text("remote_result_id"),
    remoteArtifactId: text("remote_artifact_id"),
    remoteMediaId: text("remote_media_id"),
    remoteCacheId: text("remote_cache_id"),
    remoteDownloadUrl: text("remote_download_url").notNull(),
    remoteRenderUrl: text("remote_render_url"),
    sha256: text("sha256"),
    byteSize: bigint("byte_size", { mode: "number" }),
    mimeType: text("mime_type").notNull(),
    availability: remoteAssetAvailabilityEnum("availability")
      .notNull()
      .default("remote_only"),
    cachedStorageKey: text("cached_storage_key"),
    lastFetchedAt: timestamp("last_fetched_at", { withTimezone: true }),
    lastError: text("last_error"),
    metadata: jsonb("metadata")
      .$type<Record<string, unknown>>()
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: ts().notNull().defaultNow(),
    updatedAt: ts()
      .notNull()
      .defaultNow()
      .$onUpdate(() => new Date()),
  },
  (t) => ({
    attemptOwnerFk: foreignKey({
      columns: [t.resultAttemptId, t.resultId],
      foreignColumns: [resultAttempts.id, resultAttempts.resultId],
      name: "remote_asset_references_attempt_owner_fk",
    }).onDelete("no action"),
    storageUq: uniqueIndex("remote_asset_references_storage_uq").on(
      t.localStorageKey,
    ),
    localRowIdx: index("remote_asset_references_local_row_idx").on(
      t.localKind,
      t.localRowId,
    ),
    resultIdx: index("remote_asset_references_result_idx").on(t.resultId),
    attemptIdx: index("remote_asset_references_result_attempt_idx").on(
      t.resultAttemptId,
    ),
    remoteArtifactIdx: index("remote_asset_references_remote_artifact_idx").on(
      t.sourceInstanceId,
      t.remoteArtifactId,
    ),
    remoteMediaIdx: index("remote_asset_references_remote_media_idx").on(
      t.sourceInstanceId,
      t.remoteMediaId,
    ),
  }),
);

// ---------------------------------------------------------------------------
// Inferred row types
// ---------------------------------------------------------------------------
export type Category = typeof categories.$inferSelect;
export type Airfoil = typeof airfoils.$inferSelect;
export type AirfoilInsert = typeof airfoils.$inferInsert;
export type Hashtag = typeof hashtags.$inferSelect;
export type AirfoilHashtag = typeof airfoilHashtags.$inferSelect;
export type Medium = typeof mediums.$inferSelect;
export type MediumViscosityTablePoint =
  typeof mediumViscosityTablePoints.$inferSelect;
export type FlowCondition = typeof flowConditions.$inferSelect;
export type ReferenceGeometryProfile =
  typeof referenceGeometryProfiles.$inferSelect;
export type OperatingCondition = typeof operatingConditions.$inferSelect;
export type BoundaryProfile = typeof boundaryProfiles.$inferSelect;
export type MeshProfile = typeof meshProfiles.$inferSelect;
export type SolverImplementation = typeof solverImplementations.$inferSelect;
export type SolverRuntimeBuild = typeof solverRuntimeBuilds.$inferSelect;
export type SolverExecutionPool = typeof solverExecutionPools.$inferSelect;
export type SolverProfile = typeof solverProfiles.$inferSelect;
export type SchedulingProfile = typeof schedulingProfiles.$inferSelect;
export type OutputProfile = typeof outputProfiles.$inferSelect;
export type SweepDefinition = typeof sweepDefinitions.$inferSelect;
export type BoundaryCondition = typeof boundaryConditions.$inferSelect;
export type SimulationPreset = typeof simulationPresets.$inferSelect;
export type SimulationPresetAirfoilTarget =
  typeof simulationPresetAirfoilTargets.$inferSelect;
export type ResultReviewVerdict = typeof resultReviewVerdicts.$inferSelect;
export type SyncApiSetting = typeof syncApiSettings.$inferSelect;
export type SyncApiPermission = typeof syncApiPermissions.$inferSelect;
export type SyncSweepPromise = typeof syncSweepPromises.$inferSelect;
export type SyncSweepPromisePoint = typeof syncSweepPromisePoints.$inferSelect;
export type SyncImportConflict = typeof syncImportConflicts.$inferSelect;
export type RegisteredRemoteSolver =
  typeof registeredRemoteSolvers.$inferSelect;
export type SyncBrokeredEvidenceUpload =
  typeof syncBrokeredEvidenceUploads.$inferSelect;
export type SyncRemoteHubBindingReceipt =
  typeof syncRemoteHubBindingReceipts.$inferSelect;
export type RemoteAssetReference = typeof remoteAssetReferences.$inferSelect;
export type SimulationPresetRevision =
  typeof simulationPresetRevisions.$inferSelect;
export type Result = typeof results.$inferSelect;
export type ResultInsert = typeof results.$inferInsert;
export type ResultAttempt = typeof resultAttempts.$inferSelect;
export type ResultAttemptInsert = typeof resultAttempts.$inferInsert;
export type ResultReducerVersion = typeof resultReducerVersions.$inferSelect;
export type ResultAttemptMeshIdentity =
  typeof resultAttemptMeshIdentities.$inferSelect;
export type ResultInterpretation = typeof resultInterpretations.$inferSelect;
export type ResultInterpretationCycle =
  typeof resultInterpretationCycles.$inferSelect;
export type ResultInterpretationBackfillRun =
  typeof resultInterpretationBackfillRuns.$inferSelect;
export type ResultInterpretationBackfillItem =
  typeof resultInterpretationBackfillItems.$inferSelect;
export type ResultInterpretationRecoveryAction =
  typeof resultInterpretationRecoveryActions.$inferSelect;
export type ResultCanonicalSelection =
  typeof resultCanonicalSelections.$inferSelect;
export type ResultMedia = typeof resultMedia.$inferSelect;
export type ResultMediaBlob = typeof resultMediaBlobs.$inferSelect;
export type ResultMediaStorageBinding =
  typeof resultMediaStorageBindings.$inferSelect;
export type ResultMediaStorageUpload =
  typeof resultMediaStorageUploads.$inferSelect;
export type ResultEvidenceFieldInventory =
  typeof resultEvidenceFieldInventory.$inferSelect;
export type SolverEvidenceArtifact =
  typeof solverEvidenceArtifacts.$inferSelect;
export type SolverEvidenceBlob = typeof solverEvidenceBlobs.$inferSelect;
export type SolverEvidenceArchive = typeof solverEvidenceArchives.$inferSelect;
export type SolverEvidenceArtifactMember =
  typeof solverEvidenceArtifactMembers.$inferSelect;
export type SolverEvidenceOrphanQuarantine =
  typeof solverEvidenceOrphanQuarantines.$inferSelect;
export type SolverEvidenceIncompleteQuarantine =
  typeof solverEvidenceIncompleteQuarantines.$inferSelect;
export type FieldRenderCache = typeof fieldRenderCache.$inferSelect;
export type ForceHistoryRow = typeof forceHistory.$inferSelect;
export type ResultClassification = typeof resultClassifications.$inferSelect;
export type PolarFitSet = typeof polarFitSets.$inferSelect;
export type PolarFitPointRow = typeof polarFitPoints.$inferSelect;
export type SimJob = typeof simJobs.$inferSelect;
export type SweeperState = typeof sweeperState.$inferSelect;
export type SimCampaign = typeof simCampaigns.$inferSelect;
export type SimCampaignInsert = typeof simCampaigns.$inferInsert;
export type SimCampaignAirfoil = typeof simCampaignAirfoils.$inferSelect;
export type SimCampaignPlanRevision =
  typeof simCampaignPlanRevisions.$inferSelect;
export type SimCampaignPlanRevisionInsert =
  typeof simCampaignPlanRevisions.$inferInsert;
export type SimCampaignCondition = typeof simCampaignConditions.$inferSelect;
export type SimCampaignConditionInsert =
  typeof simCampaignConditions.$inferInsert;
export type SimCampaignPoint = typeof simCampaignPoints.$inferSelect;
export type SimCampaignPointInsert = typeof simCampaignPoints.$inferInsert;
export type SimCampaignProgressRow = typeof simCampaignProgress.$inferSelect;
export type SimCampaignLane = typeof simCampaignLanes.$inferSelect;
export type SimCampaignLaneStep = typeof simCampaignLaneSteps.$inferSelect;
export type SimUransVerifyQueueItem = typeof simUransVerifyQueue.$inferSelect;
export type SimUransVerifyQueueCampaign =
  typeof simUransVerifyQueueCampaigns.$inferSelect;
export type SimUransRequest = typeof simUransRequests.$inferSelect;
export type PointCorrectionRun = typeof pointCorrectionRuns.$inferSelect;
export type SimLadderSubmitRetry = typeof simLadderSubmitRetries.$inferSelect;
export type SimUransRequestCampaign =
  typeof simUransRequestCampaigns.$inferSelect;
export type SimUransVerifyQueueRequest =
  typeof simUransVerifyQueueRequests.$inferSelect;
export type SimPrecalcObligation = typeof simPrecalcObligations.$inferSelect;
export type SimPrecalcObligationAttempt =
  typeof simPrecalcObligationAttempts.$inferSelect;
export type SimPrecalcObligationCampaign =
  typeof simPrecalcObligationCampaigns.$inferSelect;
export type SimPrecalcObligationRequest =
  typeof simPrecalcObligationRequests.$inferSelect;
export type SimSolverIncident = typeof simSolverIncidents.$inferSelect;
export type SimSolverIncidentCampaign =
  typeof simSolverIncidentCampaigns.$inferSelect;
export type SimRansPolarPromotion = typeof simRansPolarPromotions.$inferSelect;
export type SimRansPolarPromotionPoint =
  typeof simRansPolarPromotionPoints.$inferSelect;

export const calculationEpochs = pgTable(
  "calculation_epochs",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    current: boolean("current").notNull().default(true),
    reason: text("reason").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    currentUq: uniqueIndex("calculation_epochs_current_uq")
      .on(table.current)
      .where(sql`${table.current}`),
  }),
);

export const polarAnalysisTargets = pgTable(
  "polar_analysis_targets",
  {
    id: text("id").primaryKey(),
    airfoilId: uuid("airfoil_id")
      .notNull()
      .references(() => airfoils.id, { onDelete: "cascade" }),
    physical: jsonb("physical").$type<Record<string, unknown>>().notNull(),
    mach: doublePrecision("mach").generatedAlwaysAs(
      sql`CASE WHEN jsonb_typeof(physical->'derived'->'mach') = 'number'
        THEN (physical->'derived'->>'mach')::double precision ELSE NULL END`,
    ),
    conditionGroupId: text("condition_group_id").generatedAlwaysAs(
      sql`encode(sha256(jsonb_send(physical - 'airfoilId' - 'geometry')), 'hex')`,
    ),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    airfoilIdx: index("polar_analysis_targets_airfoil_idx").on(table.airfoilId),
    machIdIdx: index("polar_analysis_targets_mach_id_idx").on(
      table.mach,
      table.id,
    ),
    identityCheck: check(
      "polar_analysis_targets_id_check",
      sql`${table.id} ~ '^[a-f0-9]{64}$'`,
    ),
    physicalCheck: check(
      "polar_analysis_targets_physical_check",
      sql`jsonb_typeof(${table.physical}) = 'object'`,
    ),
  }),
);

export const progressiveGenerations = pgTable(
  "progressive_generations",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    epochId: uuid("epoch_id")
      .notNull()
      .references(() => calculationEpochs.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    retainedBenchmarkCampaignId: uuid("retained_benchmark_campaign_id")
      .references(() => retainedFastV2Benchmarks.originalCampaignId),
    planRevisionId: uuid("plan_revision_id")
      .notNull()
      .references(() => simCampaignPlanRevisions.id),
    scopeKey: text("scope_key").notNull(),
    scopeSignature: text("scope_signature").notNull(),
    benchmarkOnly: boolean("benchmark_only").notNull().default(false),
    stage: smallint("stage").notNull().default(1),
    status: text("status").notNull().default("active"),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    completedAt: timestamp("completed_at", { withTimezone: true }),
  },
  (table) => ({
    scopeUq: unique(
      "progressive_generations_epoch_id_campaign_id_scope_key_key",
    ).on(table.epochId, table.campaignId, table.scopeKey),
    retainedScopeUq: uniqueIndex("progressive_generation_retained_scope_uq")
      .on(table.epochId, table.retainedBenchmarkCampaignId, table.scopeKey)
      .where(sql`${table.retainedBenchmarkCampaignId} IS NOT NULL`),
    retainedOwnerCheck: check("progressive_generation_retained_owner_check", sql`
      (${table.campaignId} IS NOT NULL AND ${table.retainedBenchmarkCampaignId} IS NULL)
      OR (${table.campaignId} IS NULL AND ${table.retainedBenchmarkCampaignId} IS NOT NULL
        AND ${table.benchmarkOnly} AND ${table.stage}=2 AND ${table.status} IN ('attention','complete'))`),
    stageCheck: check(
      "progressive_generations_stage_check",
      sql`${table.stage} IN (1, 2, 3)`,
    ),
    statusCheck: check(
      "progressive_generations_status_check",
      sql`${table.status} IN ('active', 'complete', 'attention', 'cancelled')`,
    ),
  }),
);

export const campaignProgressiveExecutionPolicies = pgTable(
  "campaign_progressive_execution_policies",
  {
    campaignId: uuid("campaign_id").primaryKey().references(() => simCampaigns.id, { onDelete: "cascade" }),
    policy: text("policy").notNull(),
    adoptedAt: timestamp("adopted_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    policyCheck: check("campaign_progressive_execution_policies_policy_check", sql`${table.policy} = 'subsonic-through-precise-v1'`),
  }),
);

export const progressiveGenerationCohorts = pgTable(
  "progressive_generation_cohorts",
  {
    generationId: uuid("generation_id").notNull().references(() => progressiveGenerations.id, { onDelete: "cascade" }),
    cohort: text("cohort").notNull(),
    stage: smallint("stage").notNull().default(1),
    status: text("status").notNull().default("active"),
    adaptiveFastDeferred: boolean("adaptive_fast_deferred").notNull().default(false),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.generationId, table.cohort] }),
    cohortCheck: check("progressive_generation_cohorts_cohort_check", sql`${table.cohort} IN ('low', 'high')`),
    stageCheck: check("progressive_generation_cohorts_stage_check", sql`${table.stage} IN (1, 2, 3)`),
    statusCheck: check("progressive_generation_cohorts_status_check", sql`${table.status} IN ('active', 'complete', 'attention')`),
  }),
);

export const progressiveGenerationCohortTargets = pgTable(
  "progressive_generation_cohort_targets",
  {
    generationId: uuid("generation_id").notNull(),
    targetId: text("target_id").notNull(),
    cohort: text("cohort").notNull(),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.generationId, table.targetId] }),
    scopeFk: foreignKey({ columns: [table.generationId, table.targetId], foreignColumns: [progressiveGenerationTargets.generationId, progressiveGenerationTargets.targetId] }).onDelete("cascade"),
    cohortFk: foreignKey({ columns: [table.generationId, table.cohort], foreignColumns: [progressiveGenerationCohorts.generationId, progressiveGenerationCohorts.cohort] }).onDelete("cascade"),
    cohortIdx: index("progressive_generation_cohort_targets_cohort_idx").on(table.generationId, table.cohort, table.targetId),
  }),
);

export const progressiveRecipeAdoptions = pgTable(
  "progressive_recipe_adoptions",
  {
    epochId: uuid("epoch_id")
      .notNull()
      .references(() => calculationEpochs.id, { onDelete: "cascade" }),
    campaignId: uuid("campaign_id")
      .notNull()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    planRevisionId: uuid("plan_revision_id")
      .notNull()
      .references(() => simCampaignPlanRevisions.id),
    policy: text("policy").notNull(),
    previousGenerationIds: uuid("previous_generation_ids").array().notNull(),
    generationId: uuid("generation_id")
      .notNull()
      .references(() => progressiveGenerations.id, { onDelete: "cascade" }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    identity: primaryKey({
      columns: [
        table.epochId,
        table.campaignId,
        table.planRevisionId,
        table.policy,
      ],
    }),
    previousRequired: check(
      "progressive_recipe_adoptions_previous_generation_ids_check",
      sql`cardinality(${table.previousGenerationIds}) > 0`,
    ),
  }),
);

export const progressiveGenerationTargets = pgTable(
  "progressive_generation_targets",
  {
    generationId: uuid("generation_id")
      .notNull()
      .references(() => progressiveGenerations.id, { onDelete: "cascade" }),
    targetId: text("target_id")
      .notNull()
      .references(() => polarAnalysisTargets.id, { onDelete: "cascade" }),
    revisionId: uuid("revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id),
    angles: doublePrecision("angles").array().notNull(),
    recipes: jsonb("recipes").$type<Record<string, unknown>>().notNull(),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.generationId, table.targetId] }),
    targetGenerationIdx: index(
      "progressive_generation_targets_target_generation_idx",
    ).on(table.targetId, table.generationId),
    anglesCheck: check(
      "progressive_generation_targets_angles_check",
      sql`cardinality(${table.angles}) > 0`,
    ),
    recipesCheck: check(
      "progressive_generation_targets_recipes_check",
      sql`jsonb_typeof(${table.recipes}) = 'object'`,
    ),
  }),
);

export const progressiveWork = pgTable(
  "progressive_work",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    generationId: uuid("generation_id").notNull(),
    targetId: text("target_id").notNull(),
    stage: smallint("stage").notNull(),
    state: text("state").notNull().default("pending"),
    leaseToken: uuid("lease_token"),
    leaseOwner: text("lease_owner"),
    leaseUntil: timestamp("lease_until", { withTimezone: true }),
    attempts: integer("attempts").notNull().default(0),
    error: text("error"),
    completedAt: timestamp("completed_at", { withTimezone: true }),
  },
  (table) => ({
    scopeFk: foreignKey({
      columns: [table.generationId, table.targetId],
      foreignColumns: [
        progressiveGenerationTargets.generationId,
        progressiveGenerationTargets.targetId,
      ],
    }).onDelete("cascade"),
    scopeUq: unique("progressive_work_generation_id_target_id_stage_key").on(
      table.generationId,
      table.targetId,
      table.stage,
    ),
    pendingIdx: index("progressive_work_pending_idx").on(
      table.generationId,
      table.stage,
      table.state,
    ),
    pendingTargetIdx: index("progressive_work_pending_target_idx")
      .on(table.generationId, table.stage, table.targetId, table.id)
      .where(sql`${table.state} = 'pending'`),
    targetOwnerIdx: index("progressive_work_target_owner_idx").on(table.targetId,table.id),
    stageCheck: check(
      "progressive_work_stage_check",
      sql`${table.stage} IN (1, 2, 3)`,
    ),
    stateCheck: check(
      "progressive_work_state_check",
      sql`${table.state} IN ('pending', 'leased', 'complete', 'gap')`,
    ),
    attemptsCheck: check(
      "progressive_work_attempts_check",
      sql`${table.attempts} >= 0`,
    ),
    leaseCheck: check(
      "progressive_work_check",
      sql`(${table.state} = 'leased') = (${table.leaseToken} IS NOT NULL AND ${table.leaseOwner} IS NOT NULL AND ${table.leaseUntil} IS NOT NULL)`,
    ),
  }),
);

/** Opt-in scheduling policy. Existing campaigns are unchanged on migration. */
export const campaignFastPassPolicies = pgTable("campaign_fast_pass_policies", {
  campaignId: uuid("campaign_id").primaryKey().references(() => simCampaigns.id, { onDelete: "cascade" }),
  policy: text("policy").notNull().default("steady-fast-passes-v1"),
  activatedAt: timestamp("activated_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
}, table => ({
  policyCheck: check("campaign_fast_pass_policy_check", sql`${table.policy} = 'steady-fast-passes-v1'`),
}));

/** Rebuildable Stage 2 scheduling state. Missing or dirty rows grant no coverage. */
export const progressiveFastPassTargets = pgTable("progressive_fast_pass_targets", {
  workId: uuid("work_id").primaryKey().references(() => progressiveWork.id, { onDelete: "cascade" }),
  campaignId: uuid("campaign_id").notNull(),
  generationId: uuid("generation_id").notNull(),
  targetId: text("target_id").notNull(),
  high: boolean("high").notNull(),
  required: integer("required").notNull(),
  credited: integer("credited").notNull().default(0),
  readyIds: uuid("ready_ids").array().notNull().default(sql`'{}'::uuid[]`),
  dirty: boolean("dirty").notNull().default(true),
  checkedAt: timestamp("checked_at", { withTimezone: true }),
}, table => ({
  scope: uniqueIndex("progressive_fast_pass_targets_scope_idx").on(table.generationId, table.targetId),
  refresh: index("progressive_fast_pass_targets_dirty_idx")
    .on(table.campaignId, table.high, table.generationId, table.workId).where(sql`${table.dirty}`),
  next: index("progressive_fast_pass_targets_next_idx")
    .on(table.campaignId, table.high, sql`greatest(2, ${table.credited} + 1)`, table.generationId, table.workId)
    .where(sql`NOT ${table.dirty} AND ${table.credited} < ${table.required}`),
  counts: check("progressive_fast_pass_counts_check", sql`${table.required} > 0
    AND ${table.credited} BETWEEN 0 AND ${table.required}
    AND cardinality(${table.readyIds}) <= ${table.required} - ${table.credited}`),
  ready: check("progressive_fast_pass_ready_check", sql`coalesce(array_ndims(${table.readyIds}), 1) = 1
    AND array_position(${table.readyIds}, NULL) IS NULL
    AND CASE WHEN ${table.dirty} THEN cardinality(${table.readyIds}) = 0 ELSE ${table.checkedAt} IS NOT NULL END`),
}));

export const progressiveWorkAttempts = pgTable(
  "progressive_work_attempts",
  {
    token: uuid("token").primaryKey(),
    workId: uuid("work_id")
      .notNull()
      .references(() => progressiveWork.id, { onDelete: "cascade" }),
    owner: text("owner").notNull(),
    startedAt: timestamp("started_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    leaseUntil: timestamp("lease_until", { withTimezone: true }).notNull(),
    outcome: text("outcome").notNull().default("running"),
    error: text("error"),
    finishedAt: timestamp("finished_at", { withTimezone: true }),
  },
  (table) => ({
    runningUq: uniqueIndex("progressive_work_attempts_running_uq")
      .on(table.workId)
      .where(sql`${table.outcome} = 'running'`),
    outcomeCheck: check(
      "progressive_work_attempts_outcome_check",
      sql`${table.outcome} IN ('running', 'complete', 'failed', 'expired', 'cancelled')`,
    ),
  }),
);

export const neuralfoilPredictions = pgTable(
  "neuralfoil_predictions",
  {
    id: text("id").primaryKey(),
    epochId: uuid("epoch_id")
      .notNull()
      .references(() => calculationEpochs.id, { onDelete: "cascade" }),
    targetId: text("target_id")
      .notNull()
      .references(() => polarAnalysisTargets.id, { onDelete: "cascade" }),
    payload: jsonb("payload").$type<Record<string, unknown>>().notNull(),
    catalogMetricsV1: jsonb("catalog_metrics_v1").generatedAlwaysAs(
      sql`public_curve_metrics_v1(payload->'alpha', payload->'coefficients')`,
    ),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    targetIdx: index("neuralfoil_predictions_target_idx").on(
      table.targetId,
      table.createdAt.desc(),
    ),
    identityCheck: check(
      "neuralfoil_predictions_id_check",
      sql`${table.id} ~ '^[a-f0-9]{64}$'`,
    ),
    payloadCheck: check(
      "neuralfoil_predictions_payload_check",
      sql`${table.payload}->>'kind' = 'prediction' AND ${table.payload}->>'method' = 'neuralfoil' AND ${table.payload}->>'cfd_evidence' = 'false'`,
    ),
  }),
);

export const progressivePredictionRepairs = pgTable(
  "progressive_prediction_repairs",
  {
    workId: uuid("work_id")
      .notNull()
      .references(() => progressiveWork.id, { onDelete: "cascade" }),
    policyVersion: text("policy_version").notNull(),
    state: text("state").notNull().default("pending"),
    attempts: integer("attempts").notNull().default(0),
    leaseToken: uuid("lease_token"),
    leaseOwner: text("lease_owner"),
    leaseUntil: timestamp("lease_until", { withTimezone: true }),
    predictionId: text("prediction_id").references(
      () => neuralfoilPredictions.id,
      { onDelete: "cascade" },
    ),
    error: text("error"),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.workId, table.policyVersion] }),
    stateCheck: check(
      "progressive_prediction_repairs_state_check",
      sql`${table.state} IN ('pending', 'leased', 'complete', 'gap')`,
    ),
    attemptCheck: check(
      "progressive_prediction_repairs_attempts_check",
      sql`${table.attempts} BETWEEN 0 AND 2`,
    ),
  }),
);

export const progressivePredictionRepairAttempts = pgTable(
  "progressive_prediction_repair_attempts",
  {
    token: uuid("token").primaryKey(),
    workId: uuid("work_id").notNull(),
    policyVersion: text("policy_version").notNull(),
    outcome: text("outcome").notNull().default("running"),
    error: text("error"),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    finishedAt: timestamp("finished_at", { withTimezone: true }),
  },
  (table) => ({
    owner: foreignKey({
      columns: [table.workId, table.policyVersion],
      foreignColumns: [
        progressivePredictionRepairs.workId,
        progressivePredictionRepairs.policyVersion,
      ],
    }).onDelete("cascade"),
    outcomeCheck: check(
      "progressive_prediction_repair_attempts_outcome_check",
      sql`${table.outcome} IN ('running', 'complete', 'failed', 'expired')`,
    ),
  }),
);

export const progressivePredictionLinks = pgTable(
  "progressive_prediction_links",
  {
    workId: uuid("work_id")
      .primaryKey()
      .references(() => progressiveWork.id, { onDelete: "cascade" }),
    predictionId: text("prediction_id")
      .notNull()
      .references(() => neuralfoilPredictions.id, { onDelete: "cascade" }),
  },
);

export const progressiveScopeRequests = pgTable(
  "progressive_scope_requests",
  {
    campaignId: uuid("campaign_id")
      .primaryKey()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    requestedVersion: bigint("requested_version", { mode: "number" })
      .notNull()
      .default(1),
    processedVersion: bigint("processed_version", { mode: "number" })
      .notNull()
      .default(0),
    requestedAt: timestamp("requested_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    processedAt: timestamp("processed_at", { withTimezone: true }),
    error: text("error"),
    generationId: uuid("generation_id").references(
      () => progressiveGenerations.id,
      { onDelete: "set null" },
    ),
  },
  (table) => ({
    pendingIdx: index("progressive_scope_requests_pending_idx")
      .on(table.requestedAt)
      .where(sql`${table.requestedVersion} > ${table.processedVersion}`),
    versionCheck: check(
      "progressive_scope_requests_check",
      sql`${table.requestedVersion} > 0 AND ${table.processedVersion} >= 0 AND ${table.processedVersion} <= ${table.requestedVersion}`,
    ),
  }),
);

export const progressiveCfdUnits = pgTable(
  "progressive_cfd_units",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    workId: uuid("work_id")
      .notNull()
      .references(() => progressiveWork.id, { onDelete: "cascade" }),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    ordinal: integer("ordinal").notNull(),
    purpose: text("purpose").notNull(),
    recipe: jsonb("recipe").$type<Record<string, unknown>>().notNull(),
    reason: text("reason").notNull(),
    policyVersion: text("policy_version").notNull(),
    activeBudgetSeconds: doublePrecision("active_budget_seconds").notNull(),
    activeSeconds: doublePrecision("active_seconds").notNull().default(0),
    state: text("state").notNull().default("pending"),
    retryAfter: timestamp("retry_after", { withTimezone: true }),
    leaseToken: uuid("lease_token"),
    leaseOwner: text("lease_owner"),
    leaseUntil: timestamp("lease_until", { withTimezone: true }),
    attempts: integer("attempts").notNull().default(0),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    error: text("error"),
  },
  (table) => ({
    angleUq: uniqueIndex("progressive_cfd_units_work_id_aoa_deg_key").on(
      table.workId,
      table.aoaDeg,
    ),
    ordinalUq: uniqueIndex("progressive_cfd_units_work_id_ordinal_key").on(
      table.workId,
      table.ordinal,
    ),
    pendingIdx: index("progressive_cfd_units_pending_idx")
      .on(table.workId, table.ordinal)
      .where(sql`${table.state} = 'pending'`),
    pendingRetryDueIdx: index("progressive_cfd_units_pending_retry_due")
      .on(table.retryAfter, table.workId)
      .where(sql`${table.state} = 'pending' AND ${table.retryAfter} IS NOT NULL`),
    completeIdx: index("progressive_cfd_units_complete_idx")
      .on(table.workId)
      .where(sql`${table.state} = 'complete'`),
    openWorkIdx: index("progressive_cfd_units_open_work_idx")
      .on(table.workId, table.state)
      .where(
        sql`${table.state} IN ('pending', 'leased', 'blocked', 'cancelled')`,
      ),
    unresolvedPreciseIdx: index("progressive_cfd_units_unresolved_precise_idx")
      .on(table.workId, table.id)
      .where(sql`${table.state} = 'gap' AND ${table.error} = 'precise evidence remains unresolved'
        AND ${table.leaseToken} IS NULL AND ${table.leaseOwner} IS NULL AND ${table.leaseUntil} IS NULL`),
    alphaCheck: check(
      "progressive_cfd_units_aoa_deg_check",
      sql`${table.aoaDeg} BETWEEN -180 AND 180`,
    ),
    ordinalCheck: check(
      "progressive_cfd_units_ordinal_check",
      sql`${table.ordinal} >= 0`,
    ),
    purposeCheck: check(
      "progressive_cfd_units_purpose_check",
      sql`${table.purpose} IN ('initial', 'adaptive', 'precise')`,
    ),
    recipeCheck: check(
      "progressive_cfd_units_recipe_check",
      sql`jsonb_typeof(${table.recipe}) = 'object'`,
    ),
    budgetCheck: check(
      "progressive_cfd_units_active_budget_seconds_check",
      sql`${table.activeBudgetSeconds} > 0 AND ${table.activeBudgetSeconds} <= 43200`,
    ),
    activeCheck: check(
      "progressive_cfd_units_active_seconds_check",
      sql`${table.activeSeconds} >= 0 AND ${table.activeSeconds} < 'Infinity'::double precision`,
    ),
    stateCheck: check(
      "progressive_cfd_units_state_check",
      sql`${table.state} IN ('pending', 'leased', 'blocked', 'complete', 'gap', 'cancelled')`,
    ),
    attemptsCheck: check(
      "progressive_cfd_units_attempts_check",
      sql`${table.attempts} BETWEEN 0 AND 5`,
    ),
    leaseCheck: check(
      "progressive_cfd_units_check",
      sql`(${table.state} = 'leased') = (${table.leaseToken} IS NOT NULL AND ${table.leaseOwner} IS NOT NULL AND ${table.leaseUntil} IS NOT NULL)`,
    ),
  }),
);

export const progressiveCfdAttempts = pgTable(
  "progressive_cfd_attempts",
  {
    token: uuid("token").primaryKey(),
    unitId: uuid("unit_id")
      .notNull()
      .references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    owner: text("owner").notNull(),
    executionRecipeId: text("execution_recipe_id").references(
      () => progressiveCfdExecutionRecipes.id,
    ),
    simJobId: uuid("sim_job_id").references(() => simJobs.id, {
      onDelete: "set null",
    }),
    startedAt: timestamp("started_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    leaseUntil: timestamp("lease_until", { withTimezone: true }).notNull(),
    outcome: text("outcome").notNull().default("running"),
    activeSeconds: doublePrecision("active_seconds").notNull().default(0),
    finishedAt: timestamp("finished_at", { withTimezone: true }),
    error: text("error"),
  },
  (table) => ({
    runningUq: uniqueIndex("progressive_cfd_attempts_running_uq")
      .on(table.unitId)
      .where(sql`${table.outcome} = 'running'`),
    jobUnitUq: uniqueIndex("progressive_cfd_attempts_job_unit_uq")
      .on(table.simJobId, table.unitId)
      .where(sql`${table.simJobId} IS NOT NULL`),
    unstartedIdx: index("progressive_cfd_attempts_unstarted_idx")
      .on(table.unitId)
      .where(sql`${table.outcome} = 'cancelled' AND ${table.activeSeconds} = 0`),
    unitLookupIdx: index("progressive_cfd_attempts_unit_lookup_idx").on(
      table.unitId,
      table.outcome,
      table.simJobId,
    ),
    outcomeCheck: check(
      "progressive_cfd_attempts_outcome_check",
      sql`${table.outcome} IN ('running', 'complete', 'failed', 'expired', 'cancelled')`,
    ),
    activeCheck: check(
      "progressive_cfd_attempts_active_seconds_check",
      sql`${table.activeSeconds} >= 0 AND ${table.activeSeconds} < 'Infinity'::double precision`,
    ),
  }),
);

/** One reviewed withdrawn completion may lend its result cell to precisely the
 * next ordinary attempt. The immutable ordinal and complete history consume the
 * authorization without rewriting any historical attempt or solver evidence. */
export const progressiveAmbiguousRansRetryAuthorizations = pgTable(
  "progressive_ambiguous_rans_retry_authorizations",
  {
    unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    workId: uuid("work_id").notNull().references(() => progressiveWork.id),
    targetId: text("target_id").notNull().references(() => polarAnalysisTargets.id),
    resultId: uuid("result_id").notNull().references(() => results.id),
    sourceAttemptToken: uuid("source_attempt_token").notNull().references(() => progressiveCfdAttempts.token),
    sourceResultAttemptId: uuid("source_result_attempt_id").notNull().references(() => resultAttempts.id),
    sourceJobId: uuid("source_job_id").notNull().references(() => simJobs.id),
    executionRecipeId: text("execution_recipe_id").notNull().references(() => progressiveCfdExecutionRecipes.id),
    nextAttemptOrdinal: smallint("next_attempt_ordinal").notNull(),
    activeSeconds: doublePrecision("active_seconds").notNull(),
    activeBudgetSeconds: doublePrecision("active_budget_seconds").notNull(),
    evidenceSignature: text("evidence_signature").notNull(),
    rawPayloadSha256: text("raw_payload_sha256").notNull(),
    reviewSignature: text("review_signature").notNull(),
    withdrawalSignature: text("withdrawal_signature").notNull(),
    lineage: jsonb("lineage").$type<Record<string, unknown>>().notNull(),
    operatorVerification: jsonb("operator_verification").$type<Record<string, unknown>>().notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
    databaseActor: text("database_actor").notNull().default(sql`current_user`),
  },
  (table) => ({
    ordinalCheck: check("ambiguous_rans_retry_ordinal_check", sql`${table.nextAttemptOrdinal} IN (2,3)`),
    budgetCheck: check("ambiguous_rans_retry_budget_check", sql`${table.activeSeconds} > 0
      AND ${table.activeSeconds} < ${table.activeBudgetSeconds} AND ${table.activeBudgetSeconds} <= 43200`),
    signaturesCheck: check("ambiguous_rans_retry_signatures_check", sql`${table.evidenceSignature} ~ '^[a-f0-9]{64}$'
      AND ${table.rawPayloadSha256} ~ '^[a-f0-9]{64}$' AND ${table.reviewSignature} ~ '^[a-f0-9]{64}$'
      AND ${table.withdrawalSignature} ~ '^[a-f0-9]{64}$'`),
    lineageCheck: check("ambiguous_rans_retry_lineage_check", sql`COALESCE(
      jsonb_typeof(${table.lineage})='object' AND octet_length(${table.lineage}::text)<=8192
      AND ${table.lineage}->>'kind' IN ('retry-withdrawn-ambiguous-rans-v1','retry-stale-selected-ambiguous-rans-v2')
      AND ${table.lineage}->>'campaignId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND ${table.lineage}->>'epochId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND ${table.lineage}->>'generationId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND ${table.lineage}->>'planRevisionId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      AND ${table.lineage}->>'sourceSignature' ~ '^[a-f0-9]{64}$'
      AND ${table.lineage}->>'stopProofSignature' ~ '^[a-f0-9]{64}$'
      AND ${table.lineage}->>'jobPayloadSha256' ~ '^[a-f0-9]{64}$'
      AND ${table.lineage}->>'physicalSha256' ~ '^[a-f0-9]{64}$', false)`),
    verificationCheck: check("ambiguous_rans_retry_verification_check", sql`COALESCE(
      jsonb_typeof(${table.operatorVerification})='object' AND octet_length(${table.operatorVerification}::text)<=8192
      AND ${table.operatorVerification}->>'kind'='operator-verified-corrected-rans-engines-v1', false)`),
  }),
);

/** One first-claim turn per campaign. This is execution metadata, separate from
 * numerical profiles, solver evidence and user-editable scheduling settings. */
export const progressiveCfdClaimTurns = pgTable(
  "progressive_cfd_claim_turns",
  {
    campaignId: uuid("campaign_id").primaryKey()
      .references(() => simCampaigns.id, { onDelete: "cascade" }),
    epochId: uuid("epoch_id").notNull()
      .references(() => calculationEpochs.id, { onDelete: "cascade" }),
    planRevisionId: uuid("plan_revision_id").notNull()
      .references(() => simCampaignPlanRevisions.id, { onDelete: "cascade" }),
    lastStage: smallint("last_stage").notNull(),
    lastPreciseMeasured: boolean("last_precise_measured").notNull().default(false),
    // Scheduling cursor carries independent epoch/plan tags for old-app writes.
    preciseCompletionCursor: jsonb("precise_completion_cursor").notNull().default(sql`'{}'::jsonb`),
  },
  (table) => ({
    stageCheck: check("progressive_cfd_claim_turns_last_stage_check", sql`${table.lastStage} IN (2, 3)`),
    completionCursorCheck: check("progressive_cfd_claim_turns_completion_cursor_check",
      sql`jsonb_typeof(${table.preciseCompletionCursor}) = 'object'`),
  }),
);

export const progressiveIngestionOwnershipRecoveries = pgTable(
  "progressive_ingestion_ownership_recoveries",
  {
    attemptToken: uuid("attempt_token").primaryKey()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    unitId: uuid("unit_id").notNull()
      .references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    simJobId: uuid("sim_job_id").notNull()
      .references(() => simJobs.id, { onDelete: "cascade" }),
    manifestSignature: text("manifest_signature").notNull(),
    manifest: jsonb("manifest").$type<Record<string, unknown>>().notNull(),
    priorState: jsonb("prior_state").$type<Record<string, unknown>>().notNull(),
    restoredLeaseUntil: timestamp("restored_lease_until", { withTimezone: true }).notNull(),
    restoredAt: timestamp("restored_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
    databaseActor: text("database_actor").notNull().default(sql`current_user`),
  },
  (table) => ({
    jobIdx: index("progressive_ingestion_ownership_recoveries_job_idx").on(table.simJobId, table.unitId),
    signatureCheck: check("progressive_ingestion_ownership_recoveries_manifest_signature_check",
      sql`${table.manifestSignature} ~ '^[a-f0-9]{64}$'`),
    manifestCheck: check("progressive_ingestion_ownership_recoveries_manifest_check",
      sql`jsonb_typeof(${table.manifest}) = 'object'`),
    priorCheck: check("progressive_ingestion_ownership_recoveries_prior_state_check",
      sql`jsonb_typeof(${table.priorState}) = 'object'`),
  }),
);

export const progressiveCfdBudgetExtensions = pgTable(
  "progressive_cfd_budget_extensions",
  {
    unitId: uuid("unit_id")
      .primaryKey()
      .references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    sourceAttemptToken: uuid("source_attempt_token")
      .notNull()
      .unique()
      .references(() => progressiveCfdAttempts.token),
    sourceResultAttemptId: uuid("source_result_attempt_id")
      .notNull()
      .unique()
      .references(() => resultAttempts.id),
    sourceEvidenceSignature: text("source_evidence_signature").notNull(),
    sourceEngineJobId: text("source_engine_job_id").notNull(),
    sourceEngineCaseSlug: text("source_engine_case_slug").notNull(),
    extensionSeconds: doublePrecision("extension_seconds").notNull(),
    policyVersion: text("policy_version").notNull(),
    state: text("state").notNull().default("pending"),
    claimAttemptToken: uuid("claim_attempt_token")
      .unique()
      .references(() => progressiveCfdAttempts.token),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    claimedAt: timestamp("claimed_at", { withTimezone: true }),
    consumedAt: timestamp("consumed_at", { withTimezone: true }),
  },
  (table) => ({
    pendingIdx: index("progressive_cfd_budget_extensions_pending_idx")
      .on(table.state, table.createdAt)
      .where(sql`${table.state} = 'pending'`),
    signatureCheck: check(
      "progressive_cfd_budget_extensions_signature_check",
      sql`${table.sourceEvidenceSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    secondsCheck: check(
      "progressive_cfd_budget_extensions_seconds_check",
      sql`${table.extensionSeconds} > 0 AND ${table.extensionSeconds} <= 43200`,
    ),
    stateCheck: check(
      "progressive_cfd_budget_extensions_state_check",
      sql`${table.state} IN ('pending', 'claimed', 'consumed', 'exhausted')`,
    ),
    claimCheck: check(
      "progressive_cfd_budget_extensions_claim_check",
      sql`(${table.state} = 'pending' AND ${table.claimAttemptToken} IS NULL AND ${table.claimedAt} IS NULL AND ${table.consumedAt} IS NULL)
        OR (${table.state} = 'claimed' AND ${table.claimAttemptToken} IS NOT NULL AND ${table.claimedAt} IS NOT NULL AND ${table.consumedAt} IS NULL)
        OR (${table.state} IN ('consumed', 'exhausted') AND ${table.claimAttemptToken} IS NOT NULL AND ${table.claimedAt} IS NOT NULL AND ${table.consumedAt} IS NOT NULL)`,
    ),
  }),
);

/** Operational audit only; migration 0250 enforces insert eligibility and immutability. */
export const progressiveUnusedStartExtensionReceipts = pgTable(
  "progressive_unused_start_extension_receipts",
  {
    unitId: uuid("unit_id")
      .primaryKey()
      .references(() => progressiveCfdBudgetExtensions.unitId),
    failedAttemptToken: uuid("failed_attempt_token")
      .notNull()
      .unique()
      .references(() => progressiveCfdAttempts.token),
    failedJobId: uuid("failed_job_id")
      .notNull()
      .unique()
      .references(() => simJobs.id),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    unitFk: foreignKey({
      columns: [table.unitId],
      foreignColumns: [progressiveCfdUnits.id],
    }),
    metadataCheck: check(
      "unused_start_extension_receipt_metadata_check",
      sql`COALESCE(
        jsonb_typeof(${table.receipt})='object' AND octet_length(${table.receipt}::text)<=32768
        AND ${table.receipt}->>'kind'='progressive-unused-start-extension-v1'
        AND ${table.receipt}->>'signature' ~ '^[0-9a-f]{64}$'
        AND ${table.receipt}#>>'{manifest,selection,unitId}'=${table.unitId}::text
        AND ${table.receipt}#>>'{manifest,selection,failedAttemptToken}'=${table.failedAttemptToken}::text
        AND ${table.receipt}#>>'{manifest,selection,failedJobId}'=${table.failedJobId}::text,
        false)`,
    ),
  }),
);

export const progressivePublicationRecoveries = pgTable(
  "progressive_publication_recoveries",
  {
    unitId: uuid("unit_id")
      .primaryKey()
      .references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    predecessorAttemptToken: uuid("predecessor_attempt_token")
      .notNull()
      .unique()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    simJobId: uuid("sim_job_id")
      .notNull()
      .references(() => simJobs.id, { onDelete: "cascade" }),
    reportSequence: bigint("report_sequence", { mode: "number" }).notNull(),
    reportSignature: text("report_signature").notNull(),
    cancellation: jsonb("cancellation")
      .$type<Record<string, unknown>>()
      .notNull(),
    activeSeconds: doublePrecision("active_seconds").notNull(),
    attemptsBefore: integer("attempts_before").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    sequenceCheck: check(
      "progressive_publication_recoveries_report_sequence_check",
      sql`${table.reportSequence} > 0`,
    ),
    signatureCheck: check(
      "progressive_publication_recoveries_report_signature_check",
      sql`${table.reportSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    cancellationCheck: check(
      "progressive_publication_recoveries_cancellation_check",
      sql`jsonb_typeof(${table.cancellation})='object'`,
    ),
    activeCheck: check(
      "progressive_publication_recoveries_active_seconds_check",
      sql`${table.activeSeconds} >= 0 AND ${table.activeSeconds} < 'Infinity'::double precision`,
    ),
    attemptsCheck: check(
      "progressive_publication_recoveries_attempts_before_check",
      sql`${table.attemptsBefore} BETWEEN 1 AND 2`,
    ),
  }),
);

export const progressivePublicationRecoveryClaims = pgTable(
  "progressive_publication_recovery_claims",
  {
    unitId: uuid("unit_id")
      .primaryKey()
      .references(() => progressivePublicationRecoveries.unitId, {
        onDelete: "cascade",
      }),
    attemptToken: uuid("attempt_token")
      .notNull()
      .unique()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
);

/** Ephemeral scheduling state for exact newly requeued diagnostic-only units.
 * Authentication and immutable recovery plans remain owned by their services. */
export const progressiveDiagnosticRetryReviews = pgTable(
  "progressive_diagnostic_retry_reviews",
  {
    unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete:"cascade" }),
    reviewId: uuid("review_id").notNull().defaultRandom(),
    parentAttemptToken: uuid("parent_attempt_token").notNull(),
    parentJobId: uuid("parent_job_id").notNull(),
    lastAttemptToken: uuid("last_attempt_token").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    unitVersion: text("unit_version").notNull(),
    state: text("state").notNull().default("pending"),
    nextReviewAt: timestamp("next_review_at",{ withTimezone:true }).notNull().default(sql`clock_timestamp()`),
    reviewAttempts: integer("review_attempts").notNull().default(0),
    leaseToken: uuid("lease_token"),
    leaseUntil: timestamp("lease_until",{ withTimezone:true }),
    reason: text("reason"),
    requeuedAt: timestamp("requeued_at",{ withTimezone:true }).notNull().default(sql`clock_timestamp()`),
  },
  table => ({
    dueIdx: index("progressive_diagnostic_retry_reviews_due_idx")
      .on(table.nextReviewAt,table.parentJobId,table.unitId).where(sql`${table.state}='pending'`),
    parentIdx: index("progressive_diagnostic_retry_reviews_parent_idx").on(table.parentJobId,table.unitId),
    stateCheck: check("progressive_diagnostic_retry_reviews_state_check",sql`${table.state} IN ('pending','refused')`),
    attemptsCheck: check("progressive_diagnostic_retry_reviews_review_attempts_check",sql`${table.reviewAttempts}>=0`),
    leaseCheck: check("progressive_diagnostic_retry_reviews_check",sql`(${table.leaseToken} IS NULL)=(${table.leaseUntil} IS NULL)`),
  }),
);

export const progressiveCfdRecoveryPlans = pgTable(
  "progressive_cfd_recovery_plans",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    unitId: uuid("unit_id")
      .notNull()
      .references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    ordinal: integer("ordinal").notNull(),
    parentAttemptToken: uuid("parent_attempt_token")
      .notNull()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    parentJobId: uuid("parent_job_id")
      .notNull()
      .references(() => simJobs.id, { onDelete: "cascade" }),
    diagnosticAttemptId: uuid("diagnostic_attempt_id")
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    diagnosticPointContentSignature: text("diagnostic_point_content_signature"),
    diagnosticSignature: text("diagnostic_signature").notNull(),
    scope: text("scope").notNull(),
    reason: text("reason").notNull(),
    recipe: jsonb("recipe").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    diagnosticAttempt: index("progressive_recovery_diagnostic_attempt_idx")
      .using("brin", sql`${table.diagnosticAttemptId} uuid_bloom_ops(n_distinct_per_range=128,false_positive_rate=0.001)`)
      .with({ pages_per_range: 16, autosummarize: "on" })
      .where(sql`${table.diagnosticAttemptId} IS NOT NULL`),
    diagnosticSource: foreignKey({
      name: "progressive_cfd_recovery_plans_diagnostic_source_fk",
      columns: [table.parentJobId, table.diagnosticPointContentSignature],
      foreignColumns: [progressiveRemoteDiagnosticReceipts.simJobId, progressiveRemoteDiagnosticReceipts.pointContentSignature],
    }).onDelete("cascade"),
    diagnosticSourceCheck: check(
      "progressive_cfd_recovery_plans_diagnostic_source_check",
      sql`(${table.diagnosticAttemptId} IS NOT NULL) <> (${table.diagnosticPointContentSignature} IS NOT NULL)`,
    ),
    diagnosticReceiptCheck: check(
      "progressive_cfd_recovery_plans_diagnostic_receipt_check",
      sql`${table.diagnosticPointContentSignature} IS NULL OR (${table.diagnosticPointContentSignature} ~ '^[a-f0-9]{64}$'
        AND ${table.ordinal} = 1 AND ((${table.scope} = 'original_sweep' AND ${table.reason} = 'hard_solver')
          OR (${table.scope} = 'targeted' AND ${table.reason} IN ('hard_solver', 'material_domain'))))`,
    ),
    signatureCheck: check(
      "progressive_cfd_recovery_plans_diagnostic_signature_check",
      sql`${table.diagnosticSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    scopeCheck: check(
      "progressive_cfd_recovery_plans_scope_check",
      sql`${table.scope} IN ('targeted', 'original_sweep')`,
    ),
    reasonCheck: check(
      "progressive_cfd_recovery_plans_reason_check",
      sql`${table.reason} IN ('hard_solver', 'needs_urans', 'material_domain', 'accepted_precalc')`,
    ),
    unitOrdinalUq: unique(
      "progressive_cfd_recovery_plans_unit_id_ordinal_key",
    ).on(table.unitId, table.ordinal),
    ordinalCheck: check(
      "progressive_cfd_recovery_plans_ordinal_check",
      sql`${table.ordinal} IN (1, 2)`,
    ),
    verificationCheck: check(
      "progressive_cfd_recovery_plans_check",
      sql`(${table.ordinal} = 2) = (${table.reason} = 'accepted_precalc')`,
    ),
    recipeCheck: check(
      "progressive_cfd_recovery_plans_recipe_check",
      sql`jsonb_typeof(${table.recipe}) = 'object'`,
    ),
  }),
);

export const progressiveCfdRecoveryClaims = pgTable(
  "progressive_cfd_recovery_claims",
  {
    attemptToken: uuid("attempt_token")
      .primaryKey()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    recoveryPlanId: uuid("recovery_plan_id")
      .notNull()
      .references(() => progressiveCfdRecoveryPlans.id, {
        onDelete: "cascade",
      }),
  },
  (table) => ({
    planIdx: index("progressive_cfd_recovery_claims_plan_idx").on(
      table.recoveryPlanId,
    ),
  }),
);

/** Durable once-per-recovery scheduling receipt, separate from scientific truth.
 * Identity is immutable; only an exact recovery claim or ended scope resolves debt. */
export const progressiveSteadyVacancyDiversions = pgTable("progressive_steady_vacancy_diversions", {
  recoveryPlanId: uuid("recovery_plan_id").primaryKey(),
  deferredUnitId: uuid("deferred_unit_id").notNull(),
  solverId: uuid("solver_id").notNull(),
  generationId: uuid("generation_id").notNull(),
  steadyJobId: uuid("steady_job_id").notNull().unique(),
  receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  resolvedAt: timestamp("resolved_at", { withTimezone: true }),
  resolution: text("resolution"),
}, table => ({
  oneOwed: uniqueIndex("steady_vacancy_one_owed_offer_per_solver").on(table.solverId).where(sql`${table.resolvedAt} IS NULL`),
}));

export const progressiveCfdExecutionRecipes = pgTable(
  "progressive_cfd_execution_recipes",
  {
    id: text("id").primaryKey(),
    sourceRevisionId: uuid("source_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    recipe: jsonb("recipe").$type<Record<string, unknown>>().notNull(),
    executionRevisionId: uuid("execution_revision_id")
      .notNull()
      .references(() => simulationPresetRevisions.id, { onDelete: "cascade" }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    idCheck: check(
      "progressive_cfd_execution_recipes_id_check",
      sql`${table.id} ~ '^[a-f0-9]{64}$'`,
    ),
    recipeCheck: check(
      "progressive_cfd_execution_recipes_recipe_check",
      sql`jsonb_typeof(${table.recipe}) = 'object'`,
    ),
  }),
);

export const campaignLocalStepPolicies = pgTable(
  "campaign_local_step_policies",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    sequence: bigint("sequence", { mode: "number" }).generatedAlwaysAsIdentity().notNull().unique(),
    campaignId: uuid("campaign_id").notNull().references(() => simCampaigns.id, { onDelete: "cascade" }),
    planRevisionId: uuid("plan_revision_id").notNull().references(() => simCampaignPlanRevisions.id, { onDelete: "cascade" }),
    smoothing: doublePrecision("smoothing").notNull(),
    source: text("source").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    currentIdx: index("campaign_local_step_policies_current_idx").on(table.campaignId, table.planRevisionId, table.sequence.desc()),
    smoothingCheck: check("campaign_local_step_policies_smoothing_check", sql`${table.smoothing} BETWEEN 0 AND 1`),
    sourceCheck: check("campaign_local_step_policies_source_check", sql`${table.source} IN ('default','adopted','inherited')`),
  }),
);

export const progressiveCfdLocalStepClaims = pgTable(
  "progressive_cfd_local_step_claims",
  {
    attemptToken: uuid("attempt_token").primaryKey().references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    policyId: uuid("policy_id").notNull().references(() => campaignLocalStepPolicies.id),
  },
  (table) => ({ policyIdx: index("progressive_cfd_local_step_claims_policy_idx").on(table.policyId) }),
);

export const progressiveFastWakePolicies = pgTable("progressive_fast_wake_policies", {
  reviewSha256: text("review_sha256").primaryKey(),
  generationId: uuid("generation_id").notNull().references(() => progressiveGenerations.id, { onDelete: "cascade" }),
  solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
  review: jsonb("review").notNull(),
  activatedAt: timestamp("activated_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
}, table => ({
  generation: index("progressive_fast_wake_generation_idx").on(table.generationId),
}));

export const progressiveFastWakeDisables = pgTable("progressive_fast_wake_disables", {
  reviewSha256: text("review_sha256").primaryKey().references(() => progressiveFastWakePolicies.reviewSha256, { onDelete: "cascade" }),
  disabledAt: timestamp("disabled_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
});

export const progressiveFastWakeGrants = pgTable("progressive_fast_wake_grants", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
  reviewSha256: text("review_sha256").notNull().references(() => progressiveFastWakePolicies.reviewSha256, { onDelete: "cascade" }),
  parentToken: uuid("parent_token").notNull().unique().references(() => progressiveCfdAttempts.token),
  recipeId: text("recipe_id").notNull(),
}, table => ({
  review: index("progressive_fast_wake_review_idx").on(table.reviewSha256),
}));

export const progressiveFastWakeClaims = pgTable("progressive_fast_wake_claims", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveFastWakeGrants.unitId, { onDelete: "cascade" }),
  attemptToken: uuid("attempt_token").notNull().unique().references(() => progressiveCfdAttempts.token),
});

export const progressiveFastRhoTailPolicies = pgTable("progressive_fast_rho_tail_policies", {
  reviewSha256: text("review_sha256").primaryKey(),
  generationId: uuid("generation_id").notNull().references(() => progressiveGenerations.id, { onDelete: "cascade" }),
  planRevisionId: uuid("plan_revision_id").notNull().unique().references(() => simCampaignPlanRevisions.id, { onDelete: "cascade" }),
  solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
  review: jsonb("review").notNull(),
  activatedAt: timestamp("activated_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
}, table => ({
  generation: index("progressive_fast_rho_tail_generation_idx").on(table.generationId),
}));

export const progressiveFastRhoTailDisables = pgTable("progressive_fast_rho_tail_disables", {
  reviewSha256: text("review_sha256").primaryKey().references(() => progressiveFastRhoTailPolicies.reviewSha256, { onDelete: "cascade" }),
  disabledAt: timestamp("disabled_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
});

export const progressiveFastRhoTailGrants = pgTable("progressive_fast_rho_tail_grants", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
  reviewSha256: text("review_sha256").notNull().references(() => progressiveFastRhoTailPolicies.reviewSha256, { onDelete: "cascade" }),
  position: integer("position").notNull(),
  recipeId: text("recipe_id").notNull(),
}, table => ({
  slot: unique().on(table.reviewSha256, table.position),
  review: index("progressive_fast_rho_tail_review_idx").on(table.reviewSha256),
}));

export const progressiveFastRhoTailClaims = pgTable("progressive_fast_rho_tail_claims", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveFastRhoTailGrants.unitId, { onDelete: "cascade" }),
  attemptToken: uuid("attempt_token").notNull().unique().references(() => progressiveCfdAttempts.token),
});

export const progressiveFastGasSelectorPolicies = pgTable("progressive_fast_gas_selector_policies", {
  reviewSha256: text("review_sha256").primaryKey(),
  generationId: uuid("generation_id").notNull().references(() => progressiveGenerations.id, { onDelete: "cascade" }),
  planRevisionId: uuid("plan_revision_id").notNull().unique().references(() => simCampaignPlanRevisions.id, { onDelete: "cascade" }),
  solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
  review: jsonb("review").notNull(),
  activatedAt: timestamp("activated_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
}, table => ({
  generation: index("progressive_fast_gas_selector_generation_idx").on(table.generationId),
}));

export const progressiveFastGasSelectorDisables = pgTable("progressive_fast_gas_selector_disables", {
  reviewSha256: text("review_sha256").primaryKey().references(() => progressiveFastGasSelectorPolicies.reviewSha256, { onDelete: "cascade" }),
  disabledAt: timestamp("disabled_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
});

export const progressiveFastGasSelectorGrants = pgTable("progressive_fast_gas_selector_grants", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
  reviewSha256: text("review_sha256").notNull().references(() => progressiveFastGasSelectorPolicies.reviewSha256, { onDelete: "cascade" }),
  position: integer("position").notNull(),
  recipeId: text("recipe_id").notNull(),
}, table => ({
  slot: unique().on(table.reviewSha256, table.position),
  review: index("progressive_fast_gas_selector_review_idx").on(table.reviewSha256),
}));

export const progressiveFastGasSelectorClaims = pgTable("progressive_fast_gas_selector_claims", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveFastGasSelectorGrants.unitId, { onDelete: "cascade" }),
  attemptToken: uuid("attempt_token").notNull().unique().references(() => progressiveCfdAttempts.token),
});

export const progressiveCfdRuntimeProgress = pgTable(
  "progressive_cfd_runtime_progress",
  {
    attemptToken: uuid("attempt_token")
      .primaryKey()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    engineJobId: text("engine_job_id").notNull(),
    observedAt: timestamp("observed_at", { withTimezone: true }).notNull(),
    activeSeconds: doublePrecision("active_seconds").notNull(),
    limitSeconds: doublePrecision("limit_seconds").notNull(),
    solverRunning: boolean("solver_running").notNull(),
    observation: jsonb("observation")
      .$type<Record<string, unknown>>()
      .notNull(),
    observationSignature: text("observation_signature").notNull(),
  },
  (table) => ({
    durationCheck: check(
      "progressive_cfd_runtime_progress_active_seconds_check",
      sql`${table.activeSeconds} >= 0 AND ${table.activeSeconds} < 'Infinity'::double precision`,
    ),
    limitCheck: check(
      "progressive_cfd_runtime_progress_limit_seconds_check",
      sql`${table.limitSeconds} > 0 AND ${table.limitSeconds} <= 43200`,
    ),
    observationCheck: check(
      "progressive_cfd_runtime_progress_observation_check",
      sql`jsonb_typeof(${table.observation}) = 'object'`,
    ),
    signatureCheck: check(
      "progressive_cfd_runtime_progress_observation_signature_check",
      sql`${table.observationSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveCfdEvidence = pgTable(
  "progressive_cfd_evidence",
  {
    attemptToken: uuid("attempt_token")
      .notNull()
      .references(() => progressiveCfdAttempts.token, { onDelete: "cascade" }),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    evidenceSignature: text("evidence_signature").notNull(),
    solverActiveSeconds: doublePrecision("solver_active_seconds").notNull(),
    budgetGuardExhausted: boolean("budget_guard_exhausted")
      .notNull()
      .default(false),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.attemptToken, table.resultAttemptId] }),
    evidenceUq: uniqueIndex(
      "progressive_cfd_evidence_result_attempt_id_key",
    ).on(table.resultAttemptId),
    signatureCheck: check(
      "progressive_cfd_evidence_evidence_signature_check",
      sql`${table.evidenceSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    durationCheck: check(
      "progressive_cfd_evidence_solver_active_seconds_check",
      sql`${table.solverActiveSeconds} >= 0 AND ${table.solverActiveSeconds} < 'Infinity'::double precision`,
    ),
  }),
);

export const progressiveCfdEvidenceReuses = pgTable(
  "progressive_cfd_evidence_reuses",
  {
    successorUnitId: uuid("successor_unit_id")
      .primaryKey()
      .references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
    sourceAttemptToken: uuid("source_attempt_token")
      .notNull()
      .references(() => progressiveCfdAttempts.token),
    sourceResultAttemptId: uuid("source_result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id),
    sourceEvidenceSignature: text("source_evidence_signature").notNull(),
    sourceGenerationId: uuid("source_generation_id")
      .notNull()
      .references(() => progressiveGenerations.id),
    sourceExecutionRecipeId: text("source_execution_recipe_id")
      .notNull()
      .references(() => progressiveCfdExecutionRecipes.id),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    sourceAttemptIdx: index("progressive_cfd_evidence_reuses_source_attempt_idx").on(
      table.sourceAttemptToken,
    ),
    sourceResultIdx: index("progressive_cfd_evidence_reuses_source_result_idx").on(
      table.sourceResultAttemptId,
    ),
    sourceGenerationIdx: index("progressive_cfd_evidence_reuses_source_generation_idx").on(
      table.sourceGenerationId,
    ),
    signatureCheck: check(
      "progressive_cfd_evidence_reuses_signature_check",
      sql`${table.sourceEvidenceSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveCfdStageDecisions = pgTable(
  "progressive_cfd_stage_decisions",
  {
    workId: uuid("work_id")
      .notNull()
      .references(() => progressiveWork.id, { onDelete: "cascade" }),
    ordinal: integer("ordinal").notNull(),
    kind: text("kind").notNull(),
    reason: text("reason").notNull(),
    modelId: text("model_id").references(() => progressivePolarModels.id, {
      onDelete: "cascade",
    }),
    costEvidenceId: uuid("cost_evidence_id").references(
      () => resultAttempts.id,
      { onDelete: "cascade" },
    ),
    candidateAlpha: doublePrecision("candidate_alpha"),
    summary: jsonb("summary").$type<Record<string, unknown>>().notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.workId, table.ordinal] }),
    ordinalCheck: check(
      "progressive_cfd_stage_decisions_ordinal_check",
      sql`${table.ordinal} >= 0`,
    ),
    kindCheck: check(
      "progressive_cfd_stage_decisions_kind_check",
      sql`${table.kind} IN ('adaptive', 'close_fast', 'close_precise')`,
    ),
    reasonCheck: check(
      "progressive_cfd_stage_decisions_reason_check",
      sql`length(${table.reason}) > 0`,
    ),
    summaryCheck: check(
      "progressive_cfd_stage_decisions_summary_check",
      sql`jsonb_typeof(${table.summary}) = 'object'`,
    ),
    shapeCheck: check(
      "progressive_cfd_stage_decisions_check",
      sql`(${table.kind} = 'adaptive' AND ${table.candidateAlpha} IS NOT NULL
      AND ${table.candidateAlpha} > '-Infinity'::double precision AND ${table.candidateAlpha} < 'Infinity'::double precision
      AND ${table.modelId} IS NOT NULL AND ${table.costEvidenceId} IS NOT NULL)
      OR (${table.kind} <> 'adaptive' AND ${table.candidateAlpha} IS NULL)`,
    ),
  }),
);

export const progressiveCfdExecutionStops = pgTable(
  "progressive_cfd_execution_stops",
  {
    simJobId: uuid("sim_job_id")
      .primaryKey()
      .references(() => simJobs.id, { onDelete: "cascade" }),
    engineJobId: text("engine_job_id").notNull(),
    epochId: uuid("epoch_id")
      .notNull()
      .references(() => calculationEpochs.id, { onDelete: "cascade" }),
    proof: jsonb("proof").$type<Record<string, unknown>>().notNull(),
    proofSignature: text("proof_signature").notNull(),
    observedAt: timestamp("observed_at", { withTimezone: true }).notNull(),
    acknowledgedAt: timestamp("acknowledged_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    epochIdx: index("progressive_cfd_execution_stops_epoch_idx").on(
      table.epochId,
    ),
    proofCheck: check(
      "progressive_cfd_execution_stops_proof_check",
      sql`jsonb_typeof(${table.proof}) = 'object' AND ${table.proof}->>'execution_stopped' = 'true'`,
    ),
    signatureCheck: check(
      "progressive_cfd_execution_stops_proof_signature_check",
      sql`${table.proofSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveRemoteDispatches = pgTable(
  "progressive_remote_dispatches",
  {
    simJobId: uuid("sim_job_id")
      .primaryKey()
      .references(() => simJobs.id, { onDelete: "restrict" }),
    promiseId: uuid("promise_id")
      .notNull()
      .unique()
      .references(() => syncSweepPromises.id, { onDelete: "restrict" }),
    solverId: uuid("solver_id")
      .notNull()
      .references(() => registeredRemoteSolvers.id, { onDelete: "restrict" }),
    cpuSlots: integer("cpu_slots").notNull(),
    contentSignature: text("content_signature").notNull(),
    envelope: jsonb("envelope").$type<Record<string, unknown>>().notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    solverIdx: index("progressive_remote_dispatches_solver_idx").on(
      table.solverId,
    ),
    solverCreatedIdx: index(
      "progressive_remote_dispatches_solver_created_idx",
    ).on(table.solverId, table.createdAt, table.simJobId),
    slotsCheck: check(
      "progressive_remote_dispatches_cpu_slots_check",
      sql`${table.cpuSlots} > 0`,
    ),
    signatureCheck: check(
      "progressive_remote_dispatches_content_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    envelopeCheck: check(
      "progressive_remote_dispatches_check",
      sql`
      coalesce(jsonb_typeof(${table.envelope}) = 'object'
      AND ${table.envelope}->>'version' = '1'
      AND ${table.envelope}->>'solverId' = ${table.solverId}::text
      AND ${table.envelope}->>'promiseId' = ${table.promiseId}::text
      AND ${table.envelope}->>'contentSignature' = ${table.contentSignature}
      AND ${table.envelope}#>>'{scope,executionId}' = ${table.simJobId}::text
      AND ${table.envelope}#>>'{request,execution_id}' = ${table.simJobId}::text, false)
    `,
    ),
  }),
);

export const progressiveReportArchiveBundles = pgTable(
  "progressive_report_archive_bundles",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    sourceKind: text("source_kind").notNull(),
    simJobId: uuid("sim_job_id").notNull(),
    bucket: text("bucket").notNull(),
    objectKey: text("object_key").notNull(),
    generation: text("generation").notNull(),
    mimeType: text("mime_type").notNull().default("application/gzip"),
    compression: text("compression").notNull().default("gzip"),
    archiveFormat: text("archive_format").notNull().default("jsonl"),
    storedSha256: text("stored_sha256").notNull(),
    storedByteSize: bigint("stored_byte_size", { mode: "number" }).notNull(),
    crc32c: text("crc32c").notNull(),
    memberCount: integer("member_count").notNull(),
    firstSequence: bigint("first_sequence", { mode: "number" }).notNull(),
    lastSequence: bigint("last_sequence", { mode: "number" }).notNull(),
    verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull(),
    workerResultSha256: text("worker_result_sha256"),
    legacyInstanceId: uuid("legacy_instance_id"),
    legacySolverId: uuid("legacy_solver_id"),
    legacyScopeSha256: text("legacy_scope_sha256"),
    legacyPageMemberCount: integer("legacy_page_member_count"),
    legacyReadMode: text("legacy_read_mode"),
    legacyLocalStorageKey: text("legacy_local_storage_key"),
    legacyLocalVerifiedAt: timestamp("legacy_local_verified_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    executionIdx: index("progressive_report_archive_bundles_execution_idx").on(
      table.sourceKind,
      table.simJobId,
      table.firstSequence,
    ),
    objectJobUq: unique("progressive_report_archive_bundles_object_job_uq").on(
      table.bucket, table.objectKey, table.generation, table.simJobId,
    ),
    workerVolumeIdx: index("progressive_report_archive_worker_volume_idx").on(table.storedSha256)
      .where(sql`${table.sourceKind}='worker'`),
    canonicalObjectUq: uniqueIndex("progressive_report_archive_bundles_canonical_object_uq")
      .on(table.bucket, table.objectKey, table.generation).where(sql`${table.archiveFormat} = 'jsonl'`),
    sourceCheck: check(
      "progressive_report_archive_bundles_source_check",
      sql`${table.sourceKind} IN ('remote', 'worker')`,
    ),
    generationCheck: check(
      "progressive_report_archive_bundles_generation_check",
      sql`${table.generation} ~ '^[1-9][0-9]{0,19}$'`,
    ),
    compressionCheck: check(
      "progressive_report_archive_bundles_compression_check",
      sql`${table.compression} = 'gzip'`,
    ),
    resultShape: check("progressive_report_worker_result_shape",
      sql`(${table.archiveFormat}='worker-result-ref-v1')=(${table.workerResultSha256} IS NOT NULL)`),
    archiveFormatCheck: check("progressive_report_archive_bundles_archive_format_check",
      sql`${table.archiveFormat} IN ('jsonl','legacy-jsonl','shared-result-v1','worker-result-ref-v1')`),
    legacyCheck: check("progressive_report_archive_bundles_legacy_check", sql`
      ((${table.archiveFormat}='jsonl' OR (${table.archiveFormat}='worker-result-ref-v1' AND ${table.sourceKind}='worker' AND ${table.mimeType}='application/gzip'
        AND ${table.memberCount} BETWEEN 1 AND 8 AND right(${table.objectKey},length('/worker/'||${table.simJobId}::text||'/'||${table.storedSha256}||'.jsonl.gz'))
          ='/worker/'||${table.simJobId}::text||'/'||${table.storedSha256}||'.jsonl.gz') OR (${table.archiveFormat}='shared-result-v1' AND ${table.sourceKind}='remote' AND ${table.mimeType}='application/gzip')) AND ${table.legacyInstanceId} IS NULL AND ${table.legacySolverId} IS NULL
        AND ${table.legacyScopeSha256} IS NULL AND ${table.legacyPageMemberCount} IS NULL
        AND ${table.legacyReadMode} IS NULL AND ${table.legacyLocalStorageKey} IS NULL AND ${table.legacyLocalVerifiedAt} IS NULL)
      OR (${table.archiveFormat}='legacy-jsonl' AND ${table.sourceKind}='worker' AND ${table.mimeType}='application/gzip'
        AND ${table.legacyInstanceId} IS NOT NULL AND ${table.legacySolverId} IS NOT NULL
        AND ${table.legacyScopeSha256} IS NOT NULL AND ${table.legacyScopeSha256} ~ '^[a-f0-9]{64}$'
        AND ${table.legacyPageMemberCount} IS NOT NULL AND ${table.legacyPageMemberCount} BETWEEN ${table.memberCount} AND 128
        AND ${table.objectKey}='legacy-worker-reports/v1/'||${table.legacyInstanceId}::text||'/'||${table.legacySolverId}::text
          ||'/'||${table.legacyScopeSha256}||'/'||${table.storedSha256}||'.jsonl.gz'
        AND ${table.legacyReadMode} IS NOT NULL AND (
          (${table.legacyReadMode}='registered-get' AND ${table.legacyLocalStorageKey} IS NULL AND ${table.legacyLocalVerifiedAt} IS NULL)
          OR (${table.legacyReadMode}='hub-local-reader' AND ${table.legacyLocalStorageKey} IS NOT NULL
            AND ${table.legacyLocalStorageKey}<>'' AND ${table.legacyLocalVerifiedAt} IS NOT NULL)))
    `),
    hashCheck: check(
      "progressive_report_archive_bundles_hash_check",
      sql`${table.storedSha256} ~ '^[a-f0-9]{64}$'`,
    ),
    sizesCheck: check(
      "progressive_report_archive_bundles_sizes_check",
      sql`${table.storedByteSize} > 0 AND ${table.memberCount} > 0 AND ${table.firstSequence} > 0 AND ${table.lastSequence} >= ${table.firstSequence}`,
    ),
  }),
);

export const progressiveReportArchiveMembers = pgTable(
  "progressive_report_archive_members",
  {
    bundleId: uuid("bundle_id")
      .notNull()
      .references(() => progressiveReportArchiveBundles.id, {
        onDelete: "restrict",
      }),
    sourceKind: text("source_kind").notNull(),
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    memberKind: text("member_kind").notNull(),
    contentSignature: text("content_signature").notNull(),
    reportSha256: text("report_sha256").notNull(),
    reportByteSize: bigint("report_byte_size", { mode: "number" }).notNull(),
    legacyRowSha256: text("legacy_row_sha256"),
    legacyRowByteSize: bigint("legacy_row_byte_size", { mode: "number" }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.sourceKind, table.simJobId, table.memberKind, table.sequence],
    }),
    signatureUq: unique("progressive_report_archive_members_signature_uq").on(
      table.sourceKind,
      table.simJobId,
      table.memberKind,
      table.contentSignature,
    ),
    bundleIdx: index("progressive_report_archive_members_bundle_idx").on(
      table.bundleId,
      table.sequence,
    ),
    sourceCheck: check(
      "progressive_report_archive_members_source_check",
      sql`${table.sourceKind} IN ('remote', 'worker')`,
    ),
    kindCheck: check(
      "progressive_report_archive_members_kind_check",
      sql`${table.memberKind} IN ('report', 'conflict')`,
    ),
    signatureCheck: check(
      "progressive_report_archive_members_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$' AND ${table.reportSha256} ~ '^[a-f0-9]{64}$'`,
    ),
    legacyRowCheck: check("progressive_report_archive_members_legacy_row_check", sql`
      (${table.legacyRowSha256} IS NULL AND ${table.legacyRowByteSize} IS NULL)
      OR (${table.legacyRowSha256} IS NOT NULL AND ${table.legacyRowSha256} ~ '^[a-f0-9]{64}$'
        AND ${table.legacyRowByteSize} IS NOT NULL AND ${table.legacyRowByteSize}>0)
    `),
    sizeCheck: check(
      "progressive_report_archive_members_size_check",
      sql`${table.sequence} > 0 AND ${table.reportByteSize} > 0`,
    ),
  }),
);

// Disabled until every report consumer has been upgraded to lossless reads.
// The bundle-to-anchor FK is initially deferred so its witness and catalog
// registration can commit together. Migration 0234 defines the deferred constraint.
export const progressiveWorkerReportResultAnchors = pgTable("progressive_worker_report_result_anchors", {
  simJobId: uuid("sim_job_id").notNull(),
  resultSha256: text("result_sha256").notNull(),
  resultByteSize: integer("result_byte_size").notNull(),
  sequence: bigint("sequence", { mode: "number" }).notNull(),
  witnessSequence: bigint("witness_sequence", { mode: "number" }).notNull(),
  sourceKind: text("source_kind").notNull().default("worker"),
  memberKind: text("member_kind").notNull().default("report"),
}, table => ({
  key: primaryKey({ columns: [table.simJobId, table.resultSha256] }),
  member: foreignKey({ columns: [table.sourceKind, table.simJobId, table.memberKind, table.sequence],
    foreignColumns: [progressiveReportArchiveMembers.sourceKind, progressiveReportArchiveMembers.simJobId,
      progressiveReportArchiveMembers.memberKind, progressiveReportArchiveMembers.sequence] }).onDelete("restrict"),
  witness: foreignKey({ columns: [table.sourceKind, table.simJobId, table.memberKind, table.witnessSequence],
    foreignColumns: [progressiveReportArchiveMembers.sourceKind, progressiveReportArchiveMembers.simJobId,
      progressiveReportArchiveMembers.memberKind, progressiveReportArchiveMembers.sequence] }).onDelete("restrict"),
}));

export const progressiveReportStoragePolicy = pgTable(
  "progressive_report_storage_policy",
  {
    id: integer("id").primaryKey(),
    normalizationEnabled: boolean("normalization_enabled")
      .notNull()
      .default(false),
  },
  (table) => ({
    singleton: check(
      "progressive_report_storage_policy_id_check",
      sql`${table.id} = 1`,
    ),
  }),
);

// Immutable transport payloads shared by report history on both sides of a sync.
export const progressiveReportResultPayloads = pgTable(
  "progressive_report_result_payloads",
  {
    contentHash: text("content_hash").primaryKey(),
    result: jsonb("result").$type<Record<string, unknown>>().notNull(),
    byteSize: bigint("byte_size", { mode: "number" }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    hashCheck: check(
      "progressive_report_result_payloads_content_hash_check",
      sql`${table.contentHash} ~ '^[a-f0-9]{64}$'`,
    ),
    objectCheck: check(
      "progressive_report_result_payloads_result_check",
      sql`jsonb_typeof(${table.result}) = 'object'`,
    ),
    sizeCheck: check(
      "progressive_report_result_payloads_byte_size_check",
      sql`${table.byteSize} = octet_length(${table.result}::text)`,
    ),
    digestCheck: check(
      "progressive_report_result_payloads_check",
      sql`${table.contentHash} = encode(sha256(convert_to(${table.result}::text, 'UTF8')), 'hex')`,
    ),
  }),
);

export const progressiveRemoteReports = pgTable(
  "progressive_remote_reports",
  {
    simJobId: uuid("sim_job_id")
      .notNull()
      .references(() => progressiveRemoteDispatches.simJobId, {
        onDelete: "cascade",
      }),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    contentSignature: text("content_signature").notNull(),
    archiveBundleId: uuid("archive_bundle_id").references(
      () => progressiveReportArchiveBundles.id,
      { onDelete: "restrict" },
    ),
    archivedAt: timestamp("archived_at", { withTimezone: true }),
    resultPayloadHash: text("result_payload_hash").references(
      () => progressiveReportResultPayloads.contentHash, { onDelete: "restrict" },
    ),
    report: jsonb("report").$type<Record<string, unknown>>().notNull(),
    receivedAt: timestamp("received_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    resultPayloadReferenceIdx: index("progressive_remote_reports_result_payload_hash_idx")
      .on(table.resultPayloadHash)
      .where(sql`${table.resultPayloadHash} IS NOT NULL`),
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    stopCandidateIdx: index("progressive_remote_reports_stop_candidate_idx")
      .on(table.simJobId)
      .where(sql`${table.report}#>>'{stopProof,execution_stopped}'='true'`),
    waitingArchiveIdx: index("progressive_remote_reports_waiting_archive_idx")
      .on(table.simJobId, table.sequence)
      .where(sql`${table.archivedAt} IS NULL`),
    receivedOrderIdx: index("progressive_remote_reports_received_order_idx")
      .on(table.receivedAt, table.simJobId, table.sequence),
    sequenceCheck: check(
      "progressive_remote_reports_sequence_check",
      sql`${table.sequence} BETWEEN 1 AND 9007199254740991`,
    ),
    signatureCheck: check(
      "progressive_remote_reports_content_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    reportCheck: check(
      "progressive_remote_reports_check",
      sql`coalesce(jsonb_typeof(${table.report}) = 'object'
      AND ${table.report}->>'version' = '1'
      AND ${table.report}->>'executionId' = ${table.simJobId}::text
      AND ${table.report}->>'sequence' = ${table.sequence}::text, false)`,
    ),
  }),
);

export const progressiveRemoteReportInventories = pgTable(
  "progressive_remote_report_inventories",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    reportContentSignature: text("report_content_signature").notNull(),
    inventorySignature: text("inventory_signature").notNull(),
    sourceCount: integer("source_count").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    report: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveRemoteReports.simJobId,
        progressiveRemoteReports.sequence,
      ],
    }).onDelete("cascade"),
    reportSignature: check(
      "progressive_remote_report_inventories_report_content_signature_check",
      sql`${table.reportContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    signature: check(
      "progressive_remote_report_inventories_inventory_signature_check",
      sql`${table.inventorySignature} ~ '^[a-f0-9]{64}$'`,
    ),
    count: check(
      "progressive_remote_report_inventories_source_count_check",
      sql`${table.sourceCount} >= 0`,
    ),
  }),
);

export const progressiveRemoteReportSources = pgTable(
  "progressive_remote_report_sources",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    aoaDeg: doublePrecision("aoa_deg").notNull(),
    caseSlug: text("case_slug"),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.sequence, table.pointContentSignature],
    }),
    inventory: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveRemoteReportInventories.simJobId,
        progressiveRemoteReportInventories.sequence,
      ],
    }).onDelete("cascade"),
    point: index("progressive_remote_report_sources_point_idx").on(
      table.simJobId,
      table.pointContentSignature,
    ),
    signature: check(
      "progressive_remote_report_sources_point_content_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    alpha: check(
      "progressive_remote_report_sources_aoa_deg_check",
      sql`${table.aoaDeg} > '-Infinity'::double precision AND ${table.aoaDeg} < 'Infinity'::double precision`,
    ),
  }),
);

export const progressiveWorkerSubmissionIntents = pgTable(
  "progressive_worker_submission_intents",
  {
    simJobId: uuid("sim_job_id")
      .primaryKey()
      .references(() => simJobs.id, { onDelete: "restrict" }),
    token: uuid("token").notNull().unique(),
    assignmentSignature: text("assignment_signature").notNull(),
    authorization: jsonb("authorization")
      .$type<Record<string, unknown>>()
      .notNull(),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    signatureCheck: check(
      "progressive_worker_submission_intents_assignment_signature_check",
      sql`${table.assignmentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    authorizationCheck: check(
      "progressive_worker_submission_intents_check",
      sql`coalesce(jsonb_typeof(${table.authorization}) = 'object'
      AND ${table.authorization}->>'kind' = 'authorized'
      AND ${table.authorization}->>'executionId' = ${table.simJobId}::text
      AND ${table.authorization}->>'contentSignature' = ${table.assignmentSignature}, false)`,
    ),
  }),
);

/** A hub scheduling preference. Assignment and scientific authority remain
 * with the ordinary progressive dispatch, its promise and signed request. */
export const registeredShortWorkWindows = pgTable(
  "registered_short_work_windows",
  {
    id: uuid("id").primaryKey(),
    solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id, {onDelete:"cascade"}),
    workId: uuid("work_id").notNull().references(() => progressiveWork.id, {onDelete:"cascade"}),
    plan: jsonb("plan").notNull().$type<Record<string, unknown>>(),
    planSha256: text("plan_sha256").notNull(),
    openedAt: timestamp("opened_at", {withTimezone:true}).notNull().default(sql`clock_timestamp()`),
    expiresAt: timestamp("expires_at", {withTimezone:true}).notNull(),
    endedAt: timestamp("ended_at", {withTimezone:true}),
    issuedJobId: uuid("issued_job_id"),
    issuedAt: timestamp("issued_at", {withTimezone:true}),
  },
  (w) => ({
    openSolver: uniqueIndex("registered_short_work_windows_open_solver_uq").on(w.solverId).where(sql`${w.endedAt} IS NULL`),
    validPlan: check("registered_short_work_windows_plan_check", sql`jsonb_typeof(${w.plan})='object'`),
    digest: check("registered_short_work_windows_plan_sha256_check", sql`${w.planSha256} ~ '^[0-9a-f]{64}$'`),
    deadline: check("registered_short_work_windows_deadline_check", sql`${w.expiresAt}>${w.openedAt} AND ${w.expiresAt}<=${w.openedAt}+interval '1 hour'`),
    issued: check("registered_short_work_windows_issued_check", sql`(${w.issuedJobId} IS NULL)=(${w.issuedAt} IS NULL)`),
  }),
);

/** Temporary hub execution policy; never changes CFD profiles or assignments. */
export const registeredShortWorkOnlyWindows = pgTable(
  "registered_short_work_only_windows",
  {
    id: uuid("id").primaryKey(),
    solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id, { onDelete: "cascade" }),
    plan: jsonb("plan").notNull().$type<Record<string, unknown>>(),
    planSha256: text("plan_sha256").notNull(),
    openedAt: timestamp("opened_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    endedAt: timestamp("ended_at", { withTimezone: true }),
  },
  (w) => ({
    openSolver: uniqueIndex("registered_short_work_only_windows_open_solver_uq").on(w.solverId).where(sql`${w.endedAt} IS NULL`),
    replay: uniqueIndex("registered_short_work_only_windows_plan_uq").on(w.solverId, w.planSha256),
    validPlan: check("registered_short_work_only_windows_plan_check", sql`jsonb_typeof(${w.plan})='object'`),
    digest: check("registered_short_work_only_windows_plan_sha256_check", sql`${w.planSha256} ~ '^[0-9a-f]{64}$'`),
    deadline: check("registered_short_work_only_windows_deadline_check", sql`${w.expiresAt}>${w.openedAt} AND ${w.expiresAt}<=${w.openedAt}+interval '7 days'`),
  }),
);

// Separate paused V4 and V5 authorities. A unit can belong to just one cohort.
export const progressiveFastRhoCohorts = pgTable("progressive_fast_rho_cohorts", {
  reviewSha256: text("review_sha256").primaryKey(),
  planRevisionId: uuid("plan_revision_id").notNull().references(() => simCampaignPlanRevisions.id, { onDelete: "cascade" }),
  generationId: uuid("generation_id").notNull().references(() => progressiveGenerations.id, { onDelete: "cascade" }),
  solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
  pilotWindowId: uuid("pilot_window_id").notNull().unique().references(() => registeredShortWorkOnlyWindows.id),
  predecessorReviewSha256: text("predecessor_review_sha256").unique().references((): AnyPgColumn => progressiveFastRhoCohorts.reviewSha256, { onDelete: "cascade" }),
  pilotReviewSha256: text("pilot_review_sha256").unique().references(() => progressiveFastRhoTailPolicies.reviewSha256, { onDelete: "cascade" }),
  header: jsonb("header").notNull(),
  memberHashes: text("member_hashes").array().notNull(),
  activatedAt: timestamp("activated_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
}, t => ({
  probe: index("progressive_fast_rho_cohorts_probe_idx").on(t.solverId,t.expiresAt),
  planPolicy: uniqueIndex("progressive_fast_rho_cohorts_plan_policy_idx").on(t.planRevisionId, sql`(${t.header}->>'policy')`),
}));

export const progressiveFastRhoCohortDisables = pgTable("progressive_fast_rho_cohort_disables", {
  reviewSha256: text("review_sha256").primaryKey().references(() => progressiveFastRhoCohorts.reviewSha256, { onDelete: "cascade" }),
  disabledAt: timestamp("disabled_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
});

export const progressiveFastRhoCohortMembers = pgTable("progressive_fast_rho_cohort_members", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete: "cascade" }),
  reviewSha256: text("review_sha256").notNull().references(() => progressiveFastRhoCohorts.reviewSha256, { onDelete: "cascade" }),
  position: integer("position").notNull(),
  workId: uuid("work_id").notNull().references(() => progressiveWork.id, { onDelete: "cascade" }),
  targetId: text("target_id").notNull().references(() => polarAnalysisTargets.id),
  receipt: jsonb("receipt").notNull(),
  receiptSha256: text("receipt_sha256").notNull(),
  windowId: uuid("window_id").references(() => registeredShortWorkOnlyWindows.id),
  attemptToken: uuid("attempt_token").unique().references(() => progressiveCfdAttempts.token),
}, t => ({
  position: unique().on(t.reviewSha256,t.position),
  work: unique().on(t.reviewSha256,t.workId),
  target: unique().on(t.reviewSha256,t.targetId),
  ready: index("progressive_fast_rho_cohort_ready_idx").on(t.reviewSha256,t.position).where(sql`${t.attemptToken} IS NULL`),
}));

// Ordinary compact authorization never creates, edits or reopens a pilot window.
export const progressiveFastRhoRollouts = pgTable("progressive_fast_rho_rollouts", {
  reviewSha256: text("review_sha256").primaryKey(),
  planRevisionId: uuid("plan_revision_id").notNull().unique().references(() => simCampaignPlanRevisions.id, { onDelete:"cascade" }),
  generationId: uuid("generation_id").notNull().references(() => progressiveGenerations.id, { onDelete:"cascade" }),
  solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
  pilotWindowId: uuid("pilot_window_id").notNull().unique().references(() => registeredShortWorkOnlyWindows.id),
  pilotReviewSha256: text("pilot_review_sha256").notNull().unique().references(() => progressiveFastRhoCohorts.reviewSha256, { onDelete:"cascade" }),
  header: jsonb("header").notNull(),
  activatedAt: timestamp("activated_at", { withTimezone:true }).notNull().default(sql`clock_timestamp()`),
  expiresAt: timestamp("expires_at", { withTimezone:true }).notNull(),
}, t => ({ probe:index("progressive_fast_rho_rollouts_probe_idx").on(t.solverId,t.expiresAt) }));

export const progressiveFastRhoRolloutDisables = pgTable("progressive_fast_rho_rollout_disables", {
  reviewSha256: text("review_sha256").primaryKey().references(() => progressiveFastRhoRollouts.reviewSha256, { onDelete:"cascade" }),
  reason: text("reason").notNull(),
  disabledAt: timestamp("disabled_at", { withTimezone:true }).notNull().default(sql`clock_timestamp()`),
});

export const progressiveFastRhoRolloutMembers = pgTable("progressive_fast_rho_rollout_members", {
  unitId: uuid("unit_id").primaryKey().references(() => progressiveCfdUnits.id, { onDelete:"cascade" }),
  reviewSha256: text("review_sha256").notNull().references(() => progressiveFastRhoRollouts.reviewSha256, { onDelete:"cascade" }),
  position: integer("position").notNull(),
  workId: uuid("work_id").notNull().references(() => progressiveWork.id, { onDelete:"cascade" }),
  targetId: text("target_id").notNull().references(() => polarAnalysisTargets.id),
  receipt: jsonb("receipt").notNull(),
  receiptSha256: text("receipt_sha256").notNull(),
  attemptToken: uuid("attempt_token").notNull().unique().references(() => progressiveCfdAttempts.token),
  claimedAt: timestamp("claimed_at", { withTimezone:true }).notNull().default(sql`clock_timestamp()`),
}, t => ({ position:unique().on(t.reviewSha256,t.position) }));

export const progressiveWorkerReports = pgTable(
  "progressive_worker_reports",
  {
    simJobId: uuid("sim_job_id")
      .notNull()
      .references(() => simJobs.id, { onDelete: "cascade" }),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    contentSignature: text("content_signature").notNull(),
    archiveBundleId: uuid("archive_bundle_id").references(
      () => progressiveReportArchiveBundles.id,
      { onDelete: "restrict" },
    ),
    archivedAt: timestamp("archived_at", { withTimezone: true }),
    resultPayloadHash: text("result_payload_hash").references(
      () => progressiveReportResultPayloads.contentHash, { onDelete: "restrict" },
    ),
    report: jsonb("report").$type<Record<string, unknown>>().notNull(),
    assignmentSignature: text("assignment_signature").generatedAlwaysAs(
      sql`report->>'assignmentSignature'`,
    ),
    stoppedEngineJobId: text("stopped_engine_job_id").generatedAlwaysAs(
      sql`CASE WHEN report#>>'{stopProof,execution_stopped}' = 'true'
        THEN report#>>'{stopProof,job_id}' END`,
    ),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    acknowledgedAt: timestamp("acknowledged_at", { withTimezone: true }),
  },
  (table) => ({
    resultPayloadReferenceIdx: index("progressive_worker_reports_result_payload_hash_idx")
      .on(table.resultPayloadHash)
      .where(sql`${table.resultPayloadHash} IS NOT NULL`),
    stagingOrderIdx: index("progressive_worker_reports_staging_order_idx")
      .on(table.createdAt, table.simJobId, table.sequence)
      .where(sql`${table.acknowledgedAt} IS NOT NULL AND jsonb_typeof(${table.report}->'result')='object'`),
    terminalStagingOrderIdx: index("progressive_worker_reports_terminal_staging_order_idx")
      .on(table.createdAt, table.simJobId, table.sequence)
      .where(sql`${table.acknowledgedAt} IS NOT NULL AND jsonb_typeof(${table.report}->'result')='object' AND ${table.stoppedEngineJobId} IS NOT NULL`),
    stagingCandidateIdx: index("progressive_worker_reports_staging_candidate_idx")
      .on(table.simJobId, table.sequence, table.createdAt)
      .where(sql`${table.acknowledgedAt} IS NOT NULL AND jsonb_typeof(${table.report}->'result')='object'`),
    stagingJobOrderIdx: index("progressive_worker_reports_staging_job_order_idx")
      .on(table.simJobId, table.createdAt, table.sequence)
      .where(sql`${table.acknowledgedAt} IS NOT NULL AND jsonb_typeof(${table.report}->'result')='object'`),
    waitingArchiveIdx: index("progressive_worker_reports_waiting_archive_idx")
      .on(table.simJobId, table.sequence)
      .where(sql`${table.archivedAt} IS NULL`),
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    pendingIdx: index("progressive_worker_reports_pending_idx")
      .on(table.simJobId, table.sequence)
      .where(sql`${table.acknowledgedAt} IS NULL`),
    publicationOrderIdx: index("progressive_worker_reports_publication_order_idx")
      .on(sql`${table.report}->>'solverId'`, table.createdAt, table.simJobId, table.sequence)
      .where(sql`${table.acknowledgedAt} IS NULL`),
    stopIdentityIdx: index("progressive_worker_reports_stop_identity_idx")
      .on(table.simJobId, table.assignmentSignature, table.stoppedEngineJobId)
      .where(sql`${table.stoppedEngineJobId} IS NOT NULL`),
    finalStopIdentityIdx: index("progressive_worker_reports_final_stop_identity_idx")
      .on(table.simJobId, table.assignmentSignature, table.stoppedEngineJobId)
      .where(sql`${table.stoppedEngineJobId} IS NOT NULL AND (
        ${table.report}#>>'{stopProof,ownership_basis}' = 'never_started_cancellation_fence'
        OR ${table.report}#>>'{result,state}' IN ('completed', 'failed', 'cancelled')
        OR (${table.report}->'result' = 'null'::jsonb
          AND ${table.report}#>>'{status,state}' = 'failed'
          AND ${table.report}#>>'{status,total_cases}' = '0'
          AND ${table.report}#>>'{status,completed_cases}' = '0'
          AND (${table.report}#>>'{status,failure_disposition}' IN ('deterministic_mesh', 'infrastructure')
            OR ${table.report}#>>'{status,continuation_failure_kind}' = 'permanent'
            OR ${table.report}#>>'{status,message}' LIKE '%continuation_source_permanent:%'))
        OR (${table.report}->'result' = 'null'::jsonb
          AND ${table.report}#>>'{status,state}' = 'cancelled'
          AND ${table.report}#>>'{status,completed_cases}' = '0')
      )`),
    sequenceCheck: check(
      "progressive_worker_reports_sequence_check",
      sql`${table.sequence} BETWEEN 1 AND 9007199254740991`,
    ),
    signatureCheck: check(
      "progressive_worker_reports_content_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    reportCheck: check(
      "progressive_worker_reports_check",
      sql`coalesce(jsonb_typeof(${table.report}) = 'object'
      AND ${table.report}->>'version' = '1'
      AND ${table.report}->>'executionId' = ${table.simJobId}::text
      AND ${table.report}->>'sequence' = ${table.sequence}::text, false)`,
    ),
  }),
);

export const progressiveWorkerReportConflicts = pgTable(
  "progressive_worker_report_conflicts",
  {
    simJobId: uuid("sim_job_id")
      .notNull()
      .references(() => simJobs.id, { onDelete: "cascade" }),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    contentSignature: text("content_signature").notNull(),
    archiveBundleId: uuid("archive_bundle_id").references(
      () => progressiveReportArchiveBundles.id,
      { onDelete: "restrict" },
    ),
    archivedAt: timestamp("archived_at", { withTimezone: true }),
    report: jsonb("report").$type<Record<string, unknown>>().notNull(),
    reason: text("reason").notNull(),
    bodySourceSequence: bigint("body_source_sequence", { mode: "number" }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    bodySourceCheck: check("progressive_worker_report_conflicts_body_source_sequence_check",
      sql`${table.bodySourceSequence} = ${table.sequence}`),
    bodySource: foreignKey({ name: "progressive_worker_conflict_body_fk",
      columns: [table.simJobId, table.bodySourceSequence],
      foreignColumns: [progressiveWorkerReports.simJobId, progressiveWorkerReports.sequence] }),
    signatureCheck: check(
      "progressive_worker_report_conflicts_content_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveRemoteProgressReceipts = pgTable(
  "progressive_remote_progress_receipts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    contentSignature: text("content_signature").notNull(),
    appliedAt: timestamp("applied_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    report: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveRemoteReports.simJobId,
        progressiveRemoteReports.sequence,
      ],
    }).onDelete("cascade"),
    signatureCheck: check(
      "progressive_remote_progress_receipts_content_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveRemoteDiagnosticReceipts = pgTable(
  "progressive_remote_diagnostic_receipts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    receivedAt: timestamp("received_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.simJobId, table.pointContentSignature] }),
    source: foreignKey({
      columns: [table.simJobId, table.sequence, table.pointContentSignature],
      foreignColumns: [progressiveRemoteReportSources.simJobId, progressiveRemoteReportSources.sequence,
        progressiveRemoteReportSources.pointContentSignature],
    }).onDelete("cascade"),
    signatureCheck: check("progressive_remote_diagnostic_receipts_point_content_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`),
    receiptCheck: check("progressive_remote_diagnostic_receipts_receipt_check",
      sql`jsonb_typeof(${table.receipt}) = 'object' AND ${table.receipt}->>'kind' = 'retained-progressive-diagnostic'`),
  }),
);

export const progressiveRemoteEvidenceReceipts = pgTable(
  "progressive_remote_evidence_receipts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .unique()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    remoteResultId: uuid("remote_result_id").notNull(),
    remoteResultAttemptId: uuid("remote_result_attempt_id").notNull(),
    storageOnly: boolean("storage_only").notNull().default(false),
    receivedAt: timestamp("received_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    report: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveRemoteReports.simJobId,
        progressiveRemoteReports.sequence,
      ],
    }).onDelete("cascade"),
    pointSignatureCheck: check(
      "progressive_remote_evidence_receipts_point_content_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveWorkerEvidenceReceipts = pgTable(
  "progressive_worker_evidence_receipts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    contentSignature: text("content_signature").notNull(),
    stagedAt: timestamp("staged_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    report: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveWorkerReports.simJobId,
        progressiveWorkerReports.sequence,
      ],
    }).onDelete("cascade"),
    signatureCheck: check(
      "progressive_worker_evidence_receipts_content_signature_check",
      sql`${table.contentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

export const progressiveWorkerReportScienceProofs = pgTable(
  "progressive_worker_report_science_proofs",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    reportContentSignature: text("report_content_signature").notNull(),
    reportSha256: text("report_sha256").notNull(),
    reportByteSize: bigint("report_byte_size", { mode: "number" }).notNull(),
    resultSha256: text("result_sha256").notNull(),
    resultByteSize: bigint("result_byte_size", { mode: "number" }).notNull(),
    envelope: jsonb("envelope").$type<Record<string, unknown>>().notNull(),
    pointSignatures: jsonb("point_signatures").$type<string[]>().notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ name: "progressive_worker_report_science_proofs_pkey", columns: [table.simJobId, table.sequence] }),
    report: foreignKey({ name: "worker_science_proof_report_fk", columns: [table.simJobId, table.sequence], foreignColumns: [progressiveWorkerReports.simJobId, progressiveWorkerReports.sequence] }).onDelete("restrict"),
    staged: foreignKey({ name: "worker_science_proof_staging_fk", columns: [table.simJobId, table.sequence], foreignColumns: [progressiveWorkerEvidenceReceipts.simJobId, progressiveWorkerEvidenceReceipts.sequence] }).onDelete("restrict"),
    resultSignatureCheck: check("worker_science_proof_hashes_check", sql`${table.reportContentSignature} ~ '^[a-f0-9]{64}$' AND ${table.reportSha256} ~ '^[a-f0-9]{64}$' AND ${table.resultSha256} ~ '^[a-f0-9]{64}$'`),
    sizeCheck: check("worker_science_proof_size_check", sql`${table.reportByteSize}>0 AND ${table.resultByteSize}>0`),
    envelopeCheck: check("worker_science_proof_envelope_check", sql`jsonb_typeof(${table.envelope})='object' AND (${table.envelope}->>'executionId') IS NOT DISTINCT FROM ${table.simJobId}::text`),
    pointsCheck: check("worker_science_proof_points_check", sql`jsonb_typeof(${table.pointSignatures})='array' AND jsonb_array_length(${table.pointSignatures}) BETWEEN 1 AND 2048`),
    resultIdx: index("progressive_worker_report_science_proofs_result_idx").on(table.simJobId, table.resultSha256, table.resultByteSize, table.sequence),
  }),
);

// Optional worker-only scheduling metadata. Source reports and their receipts
// retain separate identities. The migration owns the swappable read view.
export const progressiveWorkerStagingKeys = pgTable(
  "progressive_worker_staging_keys",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence",{mode:"number"}).notNull(),
    createdAt: timestamp("created_at",{withTimezone:true}).notNull(),
    stoppedEngineJobId: text("stopped_engine_job_id"),
  },
  (t)=>({
    primary:primaryKey({name:"progressive_worker_staging_keys_pkey",columns:[t.simJobId,t.sequence]}),
    report:foreignKey({name:"worker_staging_keys_report_fk",columns:[t.simJobId,t.sequence],
      foreignColumns:[progressiveWorkerReports.simJobId,progressiveWorkerReports.sequence]}).onDelete("cascade"),
    order:index("progressive_worker_staging_keys_order_idx").on(t.createdAt,t.simJobId,t.sequence),
    jobOrder:index("progressive_worker_staging_keys_job_order_idx").on(t.simJobId,t.createdAt,t.sequence),
    terminalOrder:index("progressive_worker_staging_keys_terminal_order_idx").on(t.createdAt,t.simJobId,t.sequence)
      .where(sql`${t.stoppedEngineJobId} IS NOT NULL`),
  }),
);

export const progressiveWorkerStagingKeyBackfill = pgTable(
  "progressive_worker_staging_key_backfill",
  {
    singleton:boolean("singleton").primaryKey(),
    trackingInstanceId:uuid("tracking_instance_id").notNull(),
    afterJob:uuid("after_job").notNull().default("00000000-0000-0000-0000-000000000000"),
    afterSequence:bigint("after_sequence",{mode:"number"}).notNull().default(0),
    complete:boolean("complete").notNull().default(false),
    readsEnabled:boolean("reads_enabled").notNull().default(false),
    indexPhase:text("index_phase").notNull().default("present"),
    parityCheckedAt:timestamp("parity_checked_at",{withTimezone:true}),
    parityCount:bigint("parity_count",{mode:"number"}),
    trackingSignature:text("tracking_signature"),
    retirementRevision:text("retirement_revision"),
  },
  (t)=>({
    singletonCheck:check("worker_staging_key_singleton_check",sql`${t.singleton}`),
    readsCheck:check("worker_staging_key_reads_check",sql`NOT ${t.readsEnabled} OR ${t.complete}`),
    phaseCheck:check("worker_staging_key_phase_check",sql`${t.indexPhase} IN ('present','retiring','retired','restoring')`),
    phaseActive:check("worker_staging_key_active_phase_check",sql`${t.indexPhase}='present' OR ${t.readsEnabled}`),
    signatureCheck:check("worker_staging_key_trigger_hash_check",sql`${t.trackingSignature} IS NULL OR ${t.trackingSignature} ~ '^[0-9a-f]{64}$'`),
    revisionCheck:check("worker_staging_key_revision_check",sql`${t.retirementRevision} IS NULL OR ${t.retirementRevision} ~ '^[0-9a-f]{40}$'`),
  }),
);

export const progressiveWorkerStagingCopies = pgTable(
  "progressive_worker_staging_copies",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    sourceSequence: bigint("source_sequence", { mode: "number" }).notNull(),
    reportSignature: text("report_signature").notNull(),
    sourceSignature: text("source_signature").notNull(),
    resultSha256: text("result_sha256").notNull(),
    resultByteSize: bigint("result_byte_size", { mode: "number" }).notNull(),
    pointSignatures: jsonb("point_signatures").$type<string[]>().notNull(),
    promiseId: uuid("promise_id").notNull(),
    solverId: uuid("solver_id").notNull(),
  },
  (t) => ({
    primary: primaryKey({
      name: "progressive_worker_staging_copies_pkey",
      columns: [t.simJobId, t.sequence],
    }),
    target: foreignKey({
      name: "worker_staging_copy_target_fk",
      columns: [t.simJobId, t.sequence],
      foreignColumns: [
        progressiveWorkerReports.simJobId,
        progressiveWorkerReports.sequence,
      ],
    }).onDelete("cascade"),
    source: foreignKey({
      name: "worker_staging_copy_source_fk",
      columns: [t.simJobId, t.sourceSequence],
      foreignColumns: [
        progressiveWorkerEvidenceReceipts.simJobId,
        progressiveWorkerEvidenceReceipts.sequence,
      ],
    }).onDelete("cascade"),
    identityCheck: check(
      "worker_staging_copy_identity_check",
      sql`${t.sourceSequence}<>${t.sequence} AND ${t.resultByteSize}>0`,
    ),
    hashCheck: check(
      "worker_staging_copy_hash_check",
      sql`${t.reportSignature} ~ '^[0-9a-f]{64}$' AND ${t.sourceSignature} ~ '^[0-9a-f]{64}$' AND ${t.resultSha256} ~ '^[0-9a-f]{64}$'`,
    ),
    pointsCheck: check(
      "worker_staging_copy_points_check",
      sql`jsonb_typeof(${t.pointSignatures})='array' AND jsonb_array_length(${t.pointSignatures}) BETWEEN 1 AND 512`,
    ),
    sourceIdx: index("worker_staging_copy_source_idx").on(
      t.simJobId,
      t.sourceSequence,
    ),
  }),
);

export const progressiveWorkerEvidenceAttempts = pgTable(
  "progressive_worker_evidence_attempts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
    pointContentSignature: text("point_content_signature").notNull(),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.sequence, table.resultAttemptId],
    }),
    receipt: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveWorkerEvidenceReceipts.simJobId,
        progressiveWorkerEvidenceReceipts.sequence,
      ],
    }).onDelete("cascade"),
    attemptIdx: index("progressive_worker_evidence_attempts_attempt_idx").on(
      table.resultAttemptId,
    ),
    pointSignatureCheck: check(
      "progressive_worker_evidence_attempts_point_content_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
  }),
);

// Scheduling keys only. The picker rechecks the original signed association, report, and live ownership.
export const progressiveWorkerDeliveryPoints = pgTable("progressive_worker_delivery_points", {
  simJobId: uuid("sim_job_id").notNull().references(() => simJobs.id, { onDelete: "cascade" }),
  pointContentSignature: text("point_content_signature").notNull(),
  attemptIds: uuid("attempt_ids").array().notNull(),
  received: boolean("received").notNull(),
}, (t) => ({
  primary: primaryKey({ name: "progressive_worker_delivery_points_pkey", columns: [t.simJobId, t.pointContentSignature] }),
  pending: index("progressive_worker_delivery_pending_point_idx").on(t.simJobId, t.pointContentSignature)
    .where(sql`NOT ${t.received} AND cardinality(${t.attemptIds})>0`),
}));

export const progressiveWorkerDeliveryOrder = pgTable("progressive_worker_delivery_order", {
  simJobId: uuid("sim_job_id").notNull(),
  sequence: bigint("sequence", { mode: "number" }).notNull(),
  resultAttemptId: uuid("result_attempt_id").notNull(),
  pointContentSignature: text("point_content_signature").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull(),
}, (t) => ({
  primary: primaryKey({ name: "progressive_worker_delivery_order_pkey", columns: [t.simJobId, t.sequence, t.resultAttemptId] }),
  source: foreignKey({ name: "worker_delivery_order_source_fk", columns: [t.simJobId,t.sequence,t.resultAttemptId],
    foreignColumns: [progressiveWorkerEvidenceAttempts.simJobId,progressiveWorkerEvidenceAttempts.sequence,progressiveWorkerEvidenceAttempts.resultAttemptId],
  }).onDelete("cascade"),
  byBinding: index("progressive_worker_delivery_binding_order_idx")
    .on(t.simJobId, t.pointContentSignature, t.resultAttemptId, t.createdAt, t.sequence),
}));

export const progressiveWorkerDeliveryDiagnostics = pgTable("progressive_worker_delivery_diagnostics", {
  resultAttemptId: uuid("result_attempt_id").primaryKey().references(() => resultAttempts.id, { onDelete: "cascade" }),
  materialDomain: boolean("material_domain").notNull(),
});

export const progressiveWorkerEvidenceDeliveryClaims = pgTable(
  "progressive_worker_evidence_delivery_claims",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    claimToken: uuid("claim_token").notNull(),
    claimExpiresAt: timestamp("claim_expires_at", {
      withTimezone: true,
    }).notNull(),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    attempt: foreignKey({
      columns: [table.simJobId, table.sequence, table.resultAttemptId],
      foreignColumns: [
        progressiveWorkerEvidenceAttempts.simJobId,
        progressiveWorkerEvidenceAttempts.sequence,
        progressiveWorkerEvidenceAttempts.resultAttemptId,
      ],
    }).onDelete("cascade"),
    pointSignatureCheck: check(
      "progressive_worker_evidence_delivery_claims_point_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    claimCheck: check(
      "progressive_worker_evidence_delivery_claims_claim_check",
      sql`${table.claimToken} IS NOT NULL AND ${table.claimExpiresAt} IS NOT NULL`,
    ),
    expiryIdx: index(
      "progressive_worker_evidence_delivery_claims_expiry_idx",
    ).on(table.claimExpiresAt),
  }),
);

export const progressiveWorkerHubReceipts = pgTable(
  "progressive_worker_hub_receipts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    deliveredAt: timestamp("delivered_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    source: foreignKey({
      columns: [table.simJobId, table.sequence, table.resultAttemptId],
      foreignColumns: [
        progressiveWorkerEvidenceAttempts.simJobId,
        progressiveWorkerEvidenceAttempts.sequence,
        progressiveWorkerEvidenceAttempts.resultAttemptId,
      ],
    }).onDelete("cascade"),
    signatureCheck: check(
      "progressive_worker_hub_receipts_point_content_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    receiptCheck: check(
      "progressive_worker_hub_receipts_receipt_check",
      sql`jsonb_typeof(${table.receipt}) = 'object'`,
    ),
  }),
);

export const progressiveWorkerStagingFailures = pgTable(
  "progressive_worker_staging_failures",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    attemptCount: integer("attempt_count").notNull(),
    retryAfter: timestamp("retry_after", { withTimezone: true }).notNull(),
    lastError: text("last_error").notNull(),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({ columns: [table.simJobId, table.sequence] }),
    source: foreignKey({
      columns: [table.simJobId, table.sequence],
      foreignColumns: [
        progressiveWorkerReports.simJobId,
        progressiveWorkerReports.sequence,
      ],
    }).onDelete("cascade"),
    attemptsCheck: check(
      "progressive_worker_staging_failures_attempt_count_check",
      sql`${table.attemptCount} > 0`,
    ),
  }),
);

export const progressiveWorkerArchiveReceipts = pgTable(
  "progressive_worker_archive_receipts",
  {
    simJobId: uuid("sim_job_id").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    brokeredUploadId: uuid("brokered_upload_id").notNull(),
    receipt: jsonb("receipt").$type<Record<string, unknown>>().notNull(),
    receivedAt: timestamp("received_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    source: foreignKey({
      columns: [table.simJobId, table.pointContentSignature],
      foreignColumns: [
        progressiveWorkerHubReceipts.simJobId,
        progressiveWorkerHubReceipts.pointContentSignature,
      ],
    }).onDelete("cascade"),
    receiptCheck: check(
      "progressive_worker_archive_receipts_receipt_check",
      sql`jsonb_typeof(${table.receipt}) = 'object'`,
    ),
  }),
);

export const progressiveWorkerArchiveReclaims = pgTable(
  "progressive_worker_archive_reclaims",
  {
    simJobId: uuid("sim_job_id").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    claimToken: uuid("claim_token"),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    attemptCount: integer("attempt_count").notNull().default(0),
    retryAfter: timestamp("retry_after", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    reclaimedBytes: bigint("reclaimed_bytes", { mode: "number" }),
    lastError: text("last_error"),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    source: foreignKey({
      columns: [table.simJobId, table.pointContentSignature],
      foreignColumns: [
        progressiveWorkerArchiveReceipts.simJobId,
        progressiveWorkerArchiveReceipts.pointContentSignature,
      ],
    }).onDelete("cascade"),
    attempts: check(
      "progressive_worker_archive_reclaims_attempt_count_check",
      sql`${table.attemptCount} >= 0`,
    ),
    bytes: check(
      "progressive_worker_archive_reclaims_reclaimed_bytes_check",
      sql`${table.reclaimedBytes} >= 0`,
    ),
    claim: check(
      "progressive_worker_archive_reclaims_check",
      sql`(${table.claimToken} IS NULL) = (${table.claimExpiresAt} IS NULL)`,
    ),
    complete: check(
      "progressive_worker_archive_reclaims_check1",
      sql`(${table.completedAt} IS NULL) = (${table.reclaimedBytes} IS NULL)`,
    ),
    due: index("progressive_worker_archive_reclaims_due_idx")
      .on(table.retryAfter)
      .where(sql`${table.completedAt} IS NULL`),
    completedOwner: index("progressive_worker_archive_reclaims_completed_owner_idx")
      .on(table.simJobId)
      .where(sql`${table.completedAt} IS NOT NULL`),
  }),
);

export const progressiveWorkerArchiveDeliveries = pgTable(
  "progressive_worker_archive_deliveries",
  {
    simJobId: uuid("sim_job_id").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    claimToken: uuid("claim_token"),
    claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }),
    attemptCount: integer("attempt_count").notNull().default(0),
    retryAfter: timestamp("retry_after", { withTimezone: true }),
    lastError: text("last_error"),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    source: foreignKey({
      columns: [table.simJobId, table.pointContentSignature],
      foreignColumns: [
        progressiveWorkerHubReceipts.simJobId,
        progressiveWorkerHubReceipts.pointContentSignature,
      ],
    }).onDelete("cascade"),
    attempts: check(
      "progressive_worker_archive_deliveries_attempt_count_check",
      sql`${table.attemptCount} >= 0`,
    ),
    claim: check(
      "progressive_worker_archive_deliveries_claim_check",
      sql`(${table.claimToken} IS NULL) = (${table.claimExpiresAt} IS NULL)`,
    ),
  }),
);

export const progressiveWorkerDeliveryFailures = pgTable(
  "progressive_worker_delivery_failures",
  {
    simJobId: uuid("sim_job_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    state: text("state").notNull(),
    attemptCount: integer("attempt_count").notNull(),
    retryAfter: timestamp("retry_after", { withTimezone: true }),
    lastHttpStatus: integer("last_http_status"),
    lastError: text("last_error").notNull(),
    remoteConflictIds: jsonb("remote_conflict_ids")
      .$type<string[]>()
      .notNull()
      .default(sql`'[]'::jsonb`),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    primary: primaryKey({
      columns: [table.simJobId, table.pointContentSignature],
    }),
    source: foreignKey({
      columns: [table.simJobId, table.sequence, table.resultAttemptId],
      foreignColumns: [
        progressiveWorkerEvidenceAttempts.simJobId,
        progressiveWorkerEvidenceAttempts.sequence,
        progressiveWorkerEvidenceAttempts.resultAttemptId,
      ],
    }).onDelete("cascade"),
    signatureCheck: check(
      "progressive_worker_delivery_failures_point_content_signature_check",
      sql`${table.pointContentSignature} ~ '^[a-f0-9]{64}$'`,
    ),
    stateCheck: check(
      "progressive_worker_delivery_failures_state_check",
      sql`${table.state} IN ('retry', 'conflict')`,
    ),
    countCheck: check(
      "progressive_worker_delivery_failures_attempt_count_check",
      sql`${table.attemptCount} > 0`,
    ),
    httpCheck: check(
      "progressive_worker_delivery_failures_last_http_status_check",
      sql`${table.lastHttpStatus} BETWEEN 100 AND 599`,
    ),
    conflictIdsCheck: check(
      "progressive_worker_delivery_failures_conflict_ids_check",
      sql`jsonb_typeof(${table.remoteConflictIds}) = 'array' AND jsonb_array_length(${table.remoteConflictIds}) <= 128
        AND (${table.state} = 'conflict' OR ${table.remoteConflictIds} = '[]'::jsonb)`,
    ),
    retryCheck: check(
      "progressive_worker_delivery_failures_check",
      sql`(${table.state} = 'retry' AND ${table.retryAfter} IS NOT NULL) OR (${table.state} = 'conflict' AND ${table.retryAfter} IS NULL)`,
    ),
  }),
);

export const progressiveWorkerAssignmentCursors = pgTable(
  "progressive_worker_assignment_cursors",
  {
    settingsId: integer("settings_id")
      .primaryKey()
      .references(() => syncApiSettings.id, { onDelete: "cascade" }),
    solverId: uuid("solver_id").notNull(),
    upstreamBaseUrl: text("upstream_base_url").notNull(),
    cycleStartedAt: timestamp("cycle_started_at", { withTimezone: true }),
    afterCreatedAt: timestamp("after_created_at", { withTimezone: true }),
    afterExecutionId: uuid("after_execution_id"),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
);

export const progressivePolarModels = pgTable("progressive_polar_models", {
  id: text("id").primaryKey(),
  predictionId: text("prediction_id")
    .notNull()
    .references(() => neuralfoilPredictions.id, { onDelete: "cascade" }),
  sourceSignature: text("source_signature").notNull(),
  request: jsonb("request").$type<Record<string, unknown>>().notNull(),
  response: jsonb("response").$type<Record<string, unknown>>().notNull(),
  catalogMetricsV1: jsonb("catalog_metrics_v1").generatedAlwaysAs(
    sql`public_curve_metrics_v1(response#>'{estimate,alpha}', response#>'{estimate,curves,composite,coefficients}')`,
  ),
  catalogCompositePresent: boolean(
    "catalog_composite_present",
  ).generatedAlwaysAs(sql`response#>'{estimate,curves,composite}' IS NOT NULL`),
  catalogPrimaryMethod: text("catalog_primary_method").generatedAlwaysAs(
    sql`coalesce(response#>>'{estimate,publication,primary_method}', 'composite')`,
  ),
  createdAt: timestamp("created_at", { withTimezone: true })
    .notNull()
    .default(sql`clock_timestamp()`),
});

export const progressivePolarGeometryVerifications = pgTable(
  "progressive_polar_geometry_verifications",
  {
    modelId: text("model_id")
      .notNull()
      .references(() => progressivePolarModels.id, { onDelete: "cascade" }),
    policyVersion: integer("policy_version").notNull().default(1),
    sourceGeometryCompatible: boolean("source_geometry_compatible").notNull(),
    checkedAt: timestamp("checked_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    key: primaryKey({ columns: [table.modelId, table.policyVersion] }),
    policyCheck: check(
      "progressive_polar_geometry_verifications_policy_version_check",
      sql`${table.policyVersion} > 0`,
    ),
  }),
);

export const progressivePolarFitWork = pgTable(
  "progressive_polar_fit_work",
  {
    predictionId: text("prediction_id")
      .primaryKey()
      .references(() => neuralfoilPredictions.id, { onDelete: "cascade" }),
    sourceVersion: integer("source_version").notNull().default(1),
    state: text("state").notNull().default("pending"),
    leaseToken: uuid("lease_token"),
    leaseOwner: text("lease_owner"),
    leaseUntil: timestamp("lease_until", { withTimezone: true }),
    attempts: integer("attempts").notNull().default(0),
    modelId: text("model_id").references(() => progressivePolarModels.id, {
      onDelete: "set null",
    }),
    policyRefreshModelId: text("policy_refresh_model_id").references(
      () => progressivePolarModels.id,
      { onDelete: "set null" },
    ),
    policyRefreshPolicyId: text("policy_refresh_policy_id"),
    error: text("error"),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    pendingIdx: index("progressive_polar_fit_work_pending_idx").on(
      table.state,
      table.updatedAt,
    ),
    policyRefreshPointerCheck: check(
      "progressive_fit_policy_refresh_pointer_check",
      sql`${table.policyRefreshModelId} IS NULL OR (${table.state} <> 'ready' AND ${table.modelId} IS NULL AND ${table.policyRefreshPolicyId} IS NOT NULL AND length(trim(${table.policyRefreshPolicyId})) > 0)`,
    ),
  }),
);

export const progressivePolarModelEvidence = pgTable(
  "progressive_polar_model_evidence",
  {
    modelId: text("model_id")
      .notNull()
      .references(() => progressivePolarModels.id, { onDelete: "cascade" }),
    attemptToken: uuid("attempt_token").notNull(),
    resultAttemptId: uuid("result_attempt_id")
      .notNull()
      .references(() => resultAttempts.id, { onDelete: "cascade" }),
  },
  (table) => ({
    pk: primaryKey({ columns: [table.modelId, table.resultAttemptId] }),
    receiptFk: foreignKey({
      columns: [table.attemptToken, table.resultAttemptId],
      foreignColumns: [
        progressiveCfdEvidence.attemptToken,
        progressiveCfdEvidence.resultAttemptId,
      ],
    }).onDelete("cascade"),
  }),
);

/** Private immutable original-PNG attachment inventory. Every column is
 * immutable result provenance or output custody, never a CFD input, public
 * media row, accepted-point marker, or scheduling/repair authority. */
export const retainedAttemptContours = pgTable(
  "retained_attempt_contours",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    version: smallint("version").notNull().default(1),
    campaignId: uuid("campaign_id").notNull().references(() => simCampaigns.id),
    resultId: uuid("result_id").notNull().references(() => results.id),
    resultAttemptId: uuid("result_attempt_id").notNull(),
    simJobId: uuid("sim_job_id").notNull().references(() => simJobs.id),
    executionToken: uuid("execution_token").notNull().references(() => progressiveCfdAttempts.token),
    solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
    promiseId: uuid("promise_id").notNull().references(() => syncSweepPromises.id),
    sourceInstanceId: text("source_instance_id").notNull(),
    remoteResultId: uuid("remote_result_id").notNull(),
    remoteResultAttemptId: uuid("remote_result_attempt_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    reportContentSignature: text("report_content_signature").notNull(),
    manifestArtifactId: uuid("manifest_artifact_id").notNull(),
    archiveId: uuid("archive_id").notNull(),
    brokeredUploadId: uuid("brokered_upload_id").notNull().references(() => syncBrokeredEvidenceUploads.id),
    scopeSignature: text("scope_signature").notNull(),
    inventorySignature: text("inventory_signature").notNull(),
    importSignature: text("import_signature").notNull(),
    registrationSignature: text("registration_signature").notNull(),
    input: jsonb("input").$type<import("./retained-attempt-contours").RetainedAttemptContourImportInput>().notNull(),
    ownership: jsonb("ownership").$type<Record<string, unknown>>().notNull(),
    objects: jsonb("objects").$type<import("./retained-attempt-contours").VerifiedRetainedAttemptContourObject[]>().notNull(),
    registeredAt: timestamp("registered_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    versionCheck: check("retained_contours_version_check", sql`${table.version}=1`),
    attemptUq: unique("retained_contours_attempt_uq").on(table.resultAttemptId),
    importUq: unique("retained_contours_import_uq").on(table.importSignature),
    remoteUq: unique("retained_contours_remote_uq").on(table.sourceInstanceId, table.remoteResultAttemptId),
    attemptOwnerFk: foreignKey({ name: "retained_contours_attempt_owner_fk",
      columns: [table.resultAttemptId, table.resultId], foreignColumns: [resultAttempts.id, resultAttempts.resultId] }),
    receiptFk: foreignKey({ name: "retained_contours_receipt_fk",
      columns: [table.simJobId, table.pointContentSignature],
      foreignColumns: [progressiveRemoteEvidenceReceipts.simJobId, progressiveRemoteEvidenceReceipts.pointContentSignature] }),
    sourceFk: foreignKey({ name: "retained_contours_source_fk",
      columns: [table.simJobId, table.sequence, table.pointContentSignature],
      foreignColumns: [progressiveRemoteReportSources.simJobId, progressiveRemoteReportSources.sequence, progressiveRemoteReportSources.pointContentSignature] }),
    manifestFk: foreignKey({ name: "retained_contours_manifest_fk",
      columns: [table.manifestArtifactId, table.resultAttemptId, table.resultId],
      foreignColumns: [solverEvidenceArtifacts.id, solverEvidenceArtifacts.resultAttemptId, solverEvidenceArtifacts.resultId] }),
    archiveFk: foreignKey({ name: "retained_contours_archive_fk", columns: [table.archiveId, table.resultAttemptId],
      foreignColumns: [solverEvidenceArchives.id, solverEvidenceArchives.resultAttemptId] }),
    signaturesCheck: check("retained_contours_signatures_check", sql`
      ${table.pointContentSignature} ~ '^[0-9a-f]{64}$' AND ${table.reportContentSignature} ~ '^[0-9a-f]{64}$'
      AND ${table.scopeSignature} ~ '^[0-9a-f]{64}$' AND ${table.inventorySignature} ~ '^[0-9a-f]{64}$'
      AND ${table.importSignature} ~ '^[0-9a-f]{64}$' AND ${table.registrationSignature} ~ '^[0-9a-f]{64}$'`),
    sourceCheck: check("retained_contours_source_check", sql`${table.sourceInstanceId} ~ '^[A-Za-z0-9._:-]{1,200}$'
      AND ${table.sequence} BETWEEN 1 AND 9007199254740991`),
    shapeCheck: check("retained_contours_shape_check", sql`jsonb_typeof(${table.ownership})='object'
      AND octet_length(${table.input}::text)<=131072
      AND retained_attempt_contour_inventory_valid(${table.input},${table.objects})`),
  }),
);

/** Private immutable original-media metadata attested by the already registered
 * worker. These fields are result provenance, not physical/numerical settings,
 * raw evidence, accepted CFD, public media, or scheduling authority. */
export const retainedContourSources = pgTable(
  "retained_contour_sources",
  {
    resultAttemptId: uuid("result_attempt_id").primaryKey(),
    version: smallint("version").notNull().default(1),
    campaignId: uuid("campaign_id").notNull().references(() => simCampaigns.id),
    resultId: uuid("result_id").notNull().references(() => results.id),
    simJobId: uuid("sim_job_id").notNull().references(() => simJobs.id),
    executionToken: uuid("execution_token").notNull().references(() => progressiveCfdAttempts.token),
    solverId: uuid("solver_id").notNull().references(() => registeredRemoteSolvers.id),
    promiseId: uuid("promise_id").notNull().references(() => syncSweepPromises.id),
    sourceInstanceId: text("source_instance_id").notNull(),
    remoteResultId: uuid("remote_result_id").notNull(),
    remoteResultAttemptId: uuid("remote_result_attempt_id").notNull(),
    sequence: bigint("sequence", { mode: "number" }).notNull(),
    pointContentSignature: text("point_content_signature").notNull(),
    reportContentSignature: text("report_content_signature").notNull(),
    manifestArtifactId: uuid("manifest_artifact_id").notNull(),
    archiveId: uuid("archive_id").notNull(),
    brokeredUploadId: uuid("brokered_upload_id").notNull().references(() => syncBrokeredEvidenceUploads.id),
    sourceSha256: text("source_sha256").notNull(),
    input: jsonb("input").$type<import("./retained-attempt-contours").RetainedAttemptContourImportInput>().notNull(),
    ownership: jsonb("ownership").$type<Record<string, unknown>>().notNull(),
    registeredAt: timestamp("registered_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  (table) => ({
    versionCheck: check("retained_contour_sources_version_check", sql`${table.version}=1`),
    shaUq: unique("retained_contour_sources_sha_uq").on(table.sourceSha256),
    remoteUq: unique("retained_contour_sources_remote_uq").on(table.sourceInstanceId, table.remoteResultAttemptId),
    attemptOwnerFk: foreignKey({ name: "retained_contour_sources_attempt_owner_fk",
      columns: [table.resultAttemptId, table.resultId], foreignColumns: [resultAttempts.id, resultAttempts.resultId] }),
    receiptFk: foreignKey({ name: "retained_contour_sources_receipt_fk",
      columns: [table.simJobId, table.pointContentSignature],
      foreignColumns: [progressiveRemoteEvidenceReceipts.simJobId, progressiveRemoteEvidenceReceipts.pointContentSignature] }),
    pointFk: foreignKey({ name: "retained_contour_sources_point_fk",
      columns: [table.simJobId, table.sequence, table.pointContentSignature],
      foreignColumns: [progressiveRemoteReportSources.simJobId, progressiveRemoteReportSources.sequence, progressiveRemoteReportSources.pointContentSignature] }),
    manifestFk: foreignKey({ name: "retained_contour_sources_manifest_fk",
      columns: [table.manifestArtifactId, table.resultAttemptId, table.resultId],
      foreignColumns: [solverEvidenceArtifacts.id, solverEvidenceArtifacts.resultAttemptId, solverEvidenceArtifacts.resultId] }),
    archiveFk: foreignKey({ name: "retained_contour_sources_archive_fk", columns: [table.archiveId, table.resultAttemptId],
      foreignColumns: [solverEvidenceArchives.id, solverEvidenceArchives.resultAttemptId] }),
    signaturesCheck: check("retained_contour_sources_signatures_check", sql`${table.sourceSha256} ~ '^[0-9a-f]{64}$'
      AND ${table.pointContentSignature} ~ '^[0-9a-f]{64}$' AND ${table.reportContentSignature} ~ '^[0-9a-f]{64}$'`),
    instanceCheck: check("retained_contour_sources_instance_check", sql`${table.sourceInstanceId} ~ '^[A-Za-z0-9._:-]{1,200}$'
      AND ${table.sequence} BETWEEN 1 AND 9007199254740991`),
    shapeCheck: check("retained_contour_sources_shape_check", sql`jsonb_typeof(${table.ownership})='object'
      AND retained_contour_source_input_valid(${table.input})`),
  }),
);

/** Private immutable acknowledgement for the single next unpublished angle
 * preserved by hz_cancelled_forensic.py. It stores only exact source/object
 * identities, hashes, sizes, counts, restore verification and bounded
 * provenance. The detached proof and raw package remain in immutable GCS; this
 * row owns no result, result-attempt, evidence-artifact, publication, or
 * deletion authority. */
export const solverEvidenceInterruptedPackages = pgTable(
  "solver_evidence_interrupted_packages",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    simJobId: uuid("sim_job_id")
      .notNull()
      .references(() => simJobs.id, { onDelete: "restrict" }),
    dispatchEpochId: uuid("dispatch_epoch_id")
      .notNull()
      .references(() => calculationEpochs.id, { onDelete: "restrict" }),
    dispatchGenerationId: uuid("dispatch_generation_id")
      .notNull()
      .references(() => progressiveGenerations.id, { onDelete: "restrict" }),
    promiseId: uuid("promise_id")
      .notNull()
      .references(() => syncSweepPromises.id, { onDelete: "restrict" }),
    registeredSolverId: uuid("registered_solver_id")
      .notNull()
      .references(() => registeredRemoteSolvers.id, { onDelete: "restrict" }),
    sourceInstanceId: text("source_instance_id").notNull(),
    engineJobId: text("engine_job_id").notNull(),
    engineCaseSlug: text("engine_case_slug").notNull(),
    scopeCasesPath: text("scope_cases_path").notNull(),
    interruptedAoaDeg: doublePrecision("interrupted_aoa_deg").notNull(),
    deliveredCaseCount: integer("delivered_case_count").notNull(),
    dispatchSignature: text("dispatch_signature").notNull(),
    scopeSha256: text("scope_sha256").notNull(),
    proofSha256: text("proof_sha256").notNull(),
    /** Detached proof JSON byte size in GCS; migration 0263 mirrors the
     * hz_cancelled_forensic.py 64 MiB MAX_JSON limit. The payload is never in DB. */
    proofByteSize: bigint("proof_byte_size", { mode: "number" }).notNull(),
    originalManifestSha256: text("original_manifest_sha256").notNull(),
    originalManifestByteSize: bigint("original_manifest_byte_size", {
      mode: "number",
    }).notNull(),
    truncatedOriginalSha256: text("truncated_original_sha256").notNull(),
    truncatedOriginalByteSize: bigint("truncated_original_byte_size", {
      mode: "number",
    }).notNull(),
    declaredMemberSetSha256: text("declared_member_set_sha256").notNull(),
    declaredMemberCount: integer("declared_member_count").notNull(),
    retainedMemberSetSha256: text("retained_member_set_sha256").notNull(),
    retainedMemberCount: integer("retained_member_count").notNull(),
    missingMemberSetSha256: text("missing_member_set_sha256").notNull(),
    missingMemberCount: integer("missing_member_count").notNull(),
    siblingDerivedMemberCount: integer("sibling_derived_member_count").notNull(),
    packageMemberSetSha256: text("package_member_set_sha256").notNull(),
    packageMemberCount: integer("package_member_count").notNull(),
    objectSha256: text("object_sha256").notNull(),
    objectByteSize: bigint("object_byte_size", { mode: "number" }).notNull(),
    objectCrc32c: text("object_crc32c").notNull(),
    objectBucket: text("object_bucket").notNull(),
    objectKey: text("object_key").notNull(),
    objectGeneration: text("object_generation").notNull(),
    verificationMode: text("verification_mode").notNull(),
    restoredMemberCount: integer("restored_member_count").notNull(),
    generationPinned: boolean("generation_pinned").notNull().default(true),
    allMembersRestored: boolean("all_members_restored").notNull().default(true),
    provenance: jsonb("provenance")
      .$type<import("./solver-evidence-interrupted-packages").InterruptedPackageProvenance>()
      .notNull(),
    verifiedAt: timestamp("verified_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .default(sql`clock_timestamp()`),
  },
  (table) => ({
    identityUq: unique(
      "solver_evidence_interrupted_packages_identity_uq",
    ).on(table.simJobId, table.scopeCasesPath),
    objectUq: unique(
      "solver_evidence_interrupted_packages_object_uq",
    ).on(table.objectBucket, table.objectKey, table.objectGeneration),
    jobIdx: index("solver_evidence_interrupted_packages_job_idx").on(
      table.simJobId,
      table.deliveredCaseCount,
    ),
    sourceIdx: index("solver_evidence_interrupted_packages_source_idx").on(
      table.sourceInstanceId,
      table.registeredSolverId,
    ),
  }),
);

export type SolverEvidenceInterruptedPackage =
  typeof solverEvidenceInterruptedPackages.$inferSelect;

/** Private raw-only custody anchors; no solver result, replay or cleanup ownership. */
export const rawInterruptedCustodyAcknowledgements = pgTable(
  "raw_interrupted_custody_acknowledgements",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    simJobId: uuid("sim_job_id").notNull().references(() => simJobs.id, { onDelete: "restrict" }),
    dispatchEpochId: uuid("dispatch_epoch_id").notNull().references(() => calculationEpochs.id, { onDelete: "restrict" }),
    dispatchGenerationId: uuid("dispatch_generation_id").notNull().references(() => progressiveGenerations.id, { onDelete: "restrict" }),
    promiseId: uuid("promise_id").notNull().references(() => syncSweepPromises.id, { onDelete: "restrict" }),
    registeredSolverId: uuid("registered_solver_id").notNull().references(() => registeredRemoteSolvers.id, { onDelete: "restrict" }),
    sourceInstanceId: text("source_instance_id").notNull(),
    engineJobId: text("engine_job_id").notNull(),
    scopeSha256: text("scope_sha256").notNull(),
    acknowledgementSha256: text("acknowledgement_sha256").notNull().unique(),
    anchors: text("anchors").notNull(),
    verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().default(sql`clock_timestamp()`),
  },
  table => ({ identity: unique("raw_interrupted_custody_job_scope_uq").on(table.simJobId, table.scopeSha256) }),
);
