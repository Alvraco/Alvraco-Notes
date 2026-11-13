// The commands of `sync_service.rs`: syncing this device's notes with another device of the same person, over the
// local network. Everything is decided in Rust (who may connect, what is accepted); the page only asks and shows.
import { listen } from "@tauri-apps/api/event";
import { invoke } from "./invoke.ts";

export interface SyncPeer {
  id: string;
  name: string;
  /** `YYYY-MM-DD HH:MM:SS` (UTC); empty if they never synced. */
  lastSync: string;
  /** Whether this device knows where the other one is (if not, the other has to start the sync). */
  canStart: boolean;
}

export interface SyncStatus {
  enabled: boolean;
  name: string;
  deviceId: string;
  /** A pairing code is out and still good. */
  pairingOpen: boolean;
  peers: SyncPeer[];
}

export interface SyncSummary {
  applied: number;
  older: number;
  rejected: number;
  dropped: number;
  oversized: number;
  files: number;
  filesMissing: number;
  filesRefused: number;
}

export const syncStatus = () => invoke<SyncStatus>("sync_status");
export const syncSetEnabled = (enabled: boolean) => invoke<void>("sync_set_enabled", { enabled });
export const syncSetName = (name: string) => invoke<void>("sync_set_name", { name });
/** Opens the pairing window and returns the code to show. */
export const syncOfferPairing = () => invoke<string>("sync_offer_pairing");
export const syncCancelPairing = () => invoke<void>("sync_cancel_pairing");
export const syncPair = (code: string) =>
  invoke<{ id: string; name: string }>("sync_pair", { code });
export const syncNow = (peer: string) => invoke<SyncSummary>("sync_now", { peer });
/** Windows only: the firewall may be keeping other devices out (no rule for this program yet). */
export const syncFirewallNeeded = () => invoke<boolean>("sync_firewall_needed");
/** Creates the rule; Windows asks the person for permission first. */
export const syncAllowFirewall = () => invoke<void>("sync_allow_firewall");
export const syncForget = (peer: string) => invoke<void>("sync_forget", { peer });

/** Something arrived from another device (a sync that was started there or here): read again what is shown. */
export function onSyncChanged(callback: () => void): () => void {
  const off = listen("sync-changed", callback);
  return () => void off.then((stop) => stop()).catch(console.error);
}
