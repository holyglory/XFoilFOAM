import { createHash } from "node:crypto";

// Operator approval is scoped to the complete readbacks and their owner
// rosters. The second readback reuses exact triples from the first. Neither
// an individual file nor a list of IDs grants any authority.
export type WallInputs = { audits: { audit: Buffer; roster: Buffer }[]; order: Buffer };

const approved = {
  audits: [{
    study: "walls114", credited: true,
    audit: "7aa9ef8fe5b1aaef31f49e4cfc648a9d80747f64fab0e3f2f27d89efacce6646",
    input: "e83c74d0f4f281e447286d16babe7a6f4856b7266a37dc13891822c091043006",
    retrieval: "2599a8c823212a295250429593e34793d821a206e5af1395fd9c4f7e5ba6e90d",
    rows: "49de53c4289b66e405be08592ffc4ecc875a34c17854ac8d448f089153d0d1cd",
    units: 1145, groups: 441, direct: 441, crossings: 156, crossedGroups: 65,
  }, {
    study: "walls115", credited: false,
    audit: "367101c48945dfc329b2654bbce4803426f6386a1e038059fb3e482a4ac2b94e",
    input: "4acac41099b8e2db7ce5cc44d6ea2aa6c45beb47461c07da9504dc52b7f2a463",
    retrieval: "92d8d861417d15bd0529cee710b93db80a49a5b59f372f383b71b78742e23a22",
    rows: "85627e0b9aa3f1e06d1fa74c365275a54cf90bddb6d08ce506dd938d3728e7a4",
    units: 494, groups: 324, direct: 136, crossings: 89, crossedGroups: 51,
  }],
  order: "62477b557ff9354d9427153aa2b0d7bb02045594917a835785fae5947d617f7a",
  overlaps: 5,
};

export function sha256(bytes: Buffer | string) {
  return createHash("sha256").update(bytes).digest("hex");
}

export function approvedWallAudit({ audits, order }: WallInputs) {
  if (audits.length === approved.audits.length && approved.order === sha256(order) &&
    approved.audits.every((pin,i) => pin.audit === sha256(audits[i].audit) && pin.input === sha256(audits[i].roster))) {
    return structuredClone(approved);
  }
  return undefined;
}
