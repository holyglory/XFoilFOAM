// The hub's operator preview and final DB binding use the same worker contract.
export {
  observedProgressiveRemoteCapabilities,
  parseProgressiveRemoteCapabilities,
  type ProgressiveRemoteCapabilities,
} from "@aerodb/db/progressive-remote-capabilities";

/** Unwind the entire provisional claim without recording evidence or failure. */
export class FastWakeCapabilityUnavailable extends Error {}
