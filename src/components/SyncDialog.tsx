import { useCallback, useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { ScanLine, X } from "lucide-react";
import { askConfirm, pendingQuestion } from "../lib/confirm";
import {
  syncAllowFirewall,
  syncCancelPairing,
  syncFirewallNeeded,
  syncForget,
  syncNow,
  syncOfferPairing,
  syncPair,
  syncSetEnabled,
  syncSetName,
  onSyncChanged,
  syncStatus,
  type SyncPeer,
  type SyncStatus,
  type SyncSummary,
} from "../lib/sync-client.ts";
import { locale, t } from "../lib/i18n.ts";
import { askLocalNetwork, localNetworkGranted } from "../lib/local-network.ts";
import { cancelScan, scanErrorText, scanQr } from "../lib/qr-scan.ts";
import { isMobile } from "../lib/viewport.ts";
import { QrCode } from "./QrCode.tsx";
import "./sync-dialog.css";

// SQLite's `datetime('now')` is UTC without a zone mark.
const when = (utc: string) =>
  new Date(`${utc.replace(" ", "T")}Z`).toLocaleString(locale, {
    dateStyle: "medium",
    timeStyle: "short",
  });

/** What a sync did, in a line (and what did not go well, if anything). */
function describe(s: SyncSummary): string[] {
  const lines = [
    s.applied + s.files > 0
      ? t("Sincronizado: {n} cambios recibidos.", { n: s.applied })
      : t("Ya estaba todo al día."),
  ];
  if (s.files > 0) lines.push(t("{n} archivos recibidos.", { n: s.files }));
  // what the sync decided for the person: nothing written is lost in silence, and what went is said
  if (s.conflicts > 0)
    lines.push(
      t(
        "{n} textos se editaron a la vez en los dos aparatos: el anterior se guardó como página «(conflicto)».",
        { n: s.conflicts },
      ),
    );
  if (s.revived > 0)
    lines.push(
      t("{n} páginas borradas aquí volvieron porque se cambiaron después en el otro aparato.", {
        n: s.revived,
      }),
    );
  if (s.removed > 0)
    lines.push(
      t("{n} páginas se borraron aquí porque se habían borrado en el otro aparato.", {
        n: s.removed,
      }),
    );
  if (s.rejected + s.dropped > 0)
    lines.push(t("{n} cambios no válidos se descartaron.", { n: s.rejected + s.dropped }));
  if (s.filesMissing > 0)
    lines.push(t("{n} archivos no estaban en el otro aparato.", { n: s.filesMissing }));
  if (s.oversized + s.filesRefused > 0)
    lines.push(
      t("{n} datos no viajaron por ser demasiado grandes.", { n: s.oversized + s.filesRefused }),
    );
  return lines;
}

/**
 * Syncing with another device of the same person, over the local network and without servers. Off until turned
 * on. Pairing: one device shows a code (two minutes, one use) and the other types it in. Everything is decided in
 * Rust (`sync_service.rs`); this only asks and shows what it answers.
 */
export function SyncDialog({
  onClose,
  onSynced,
}: {
  onClose: () => void;
  /** A sync started from here brought changes: the views need drawing anew. */
  onSynced: () => void;
}) {
  const [status, setStatus] = useState<SyncStatus | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string[]>([]);
  const [code, setCode] = useState<string | null>(null);
  const [typed, setTyped] = useState("");
  // the name being typed (null: the saved one), saved when the field is left: a half-typed name is not a name
  const [draft, setDraft] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  // Windows only: no firewall rule for this program, so other devices may not get in
  const [firewallNeeded, setFirewallNeeded] = useState(false);
  // the camera is open: the page is see-through (`html.scanning`) and shows only the hint and «Cancelar»
  const [scanning, setScanning] = useState(false);
  const scanningRef = useRef(false);
  // Android 17+: without the person's permission the phone cannot reach the PC at all
  const [lanAllowed, setLanAllowed] = useState(true);
  const peersWhenOffered = useRef(0);
  const codeRef = useRef<HTMLTextAreaElement>(null);

  const refresh = useCallback(() => {
    syncStatus()
      .then((s) => {
        setStatus(s);
        setLanAllowed(localNetworkGranted());
        // a code that was used or has expired is no longer there
        if (!s.pairingOpen) {
          setCode((current) => {
            if (current && s.peers.length > peersWhenOffered.current)
              setNotice([t("Emparejado: ya se ve el otro aparato en la lista.")]);
            return null;
          });
        }
      })
      .catch((e) => setError(String(e)));
  }, []);
  useEffect(refresh, [refresh]);
  // sync on and no permission yet: ask once when the panel shows it
  const asked = useRef(false);
  useEffect(() => {
    if (status?.enabled && !lanAllowed && !asked.current) {
      asked.current = true;
      askLocalNetwork();
    }
  }, [status?.enabled, lanAllowed]);
  const checkFirewall = useCallback(() => {
    syncFirewallNeeded()
      .then(setFirewallNeeded)
      .catch(() => setFirewallNeeded(false));
  }, []);
  useEffect(checkFirewall, [checkFirewall]);
  // a sync that the other device started while this panel is open: say what it did
  useEffect(() => onSyncChanged((summary) => setNotice(describe(summary))), []);
  // while the dialog is open, the other device can pair at any moment
  useEffect(() => {
    const timer = window.setInterval(refresh, 2000);
    return () => window.clearInterval(timer);
  }, [refresh]);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "Escape" || pendingQuestion()) return;
      // with the camera open, Back / Escape only close the camera
      if (scanningRef.current) void cancelScan().catch(() => undefined);
      else onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [onClose]);
  // closing the dialog (or the app going away) with the camera open turns it off
  useEffect(
    () => () => {
      if (scanningRef.current) void cancelScan().catch(() => undefined);
    },
    [],
  );

  /** One action at a time: its refusal is shown, not lost, and the state is read again. */
  const run = async (label: string, action: () => Promise<void>) => {
    setError(null);
    setNotice([]);
    setBusy(label);
    try {
      await action();
    } catch (e) {
      setError(String(e));
    }
    setBusy(null);
    refresh();
  };

  const toggle = (enabled: boolean) =>
    run("enable", async () => {
      await syncSetEnabled(enabled);
      if (!enabled) setCode(null);
    });

  const offer = () =>
    run("offer", async () => {
      peersWhenOffered.current = status?.peers.length ?? 0;
      setCode(await syncOfferPairing());
    });

  const cancelOffer = () =>
    run("cancel", async () => {
      await syncCancelPairing();
      setCode(null);
    });

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(code ?? "");
      setNotice([t("Código copiado.")]);
    } catch {
      // no clipboard here: the code is selected for the person to copy
      codeRef.current?.select();
    }
  };

  const pair = () =>
    run("pair", async () => {
      const paired = await syncPair(typed);
      setTyped("");
      setNotice([t("Emparejado con «{name}».", { name: paired.name })]);
    });

  const scan = async () => {
    setError(null);
    setNotice([]);
    scanningRef.current = true;
    setScanning(true);
    document.documentElement.classList.add("scanning");
    let read: string | null = null;
    try {
      read = await scanQr();
    } catch (e) {
      setError(scanErrorText(e));
    }
    document.documentElement.classList.remove("scanning");
    scanningRef.current = false;
    setScanning(false);
    if (read) {
      const code = read;
      await run("pair", async () => {
        const paired = await syncPair(code);
        setNotice([t("Emparejado con «{name}».", { name: paired.name })]);
      });
    }
  };

  const sync = (peer: SyncPeer) =>
    run(`sync:${peer.id}`, async () => {
      const summary = await syncNow(peer.id);
      setNotice(describe(summary));
      if (summary.applied + summary.files > 0) onSynced();
    });

  const allowFirewall = () =>
    run("firewall", async () => {
      await syncAllowFirewall();
      checkFirewall();
    });

  const forget = async (peer: SyncPeer) => {
    const ok = await askConfirm({
      title: t("¿Olvidar «{name}»?", { name: peer.name }),
      detail: t(
        "El otro aparato se queda con lo que ya tiene; esto solo deja de sincronizarlos. Para volver a hacerlo hay que emparejarlos otra vez.",
      ),
      confirmLabel: t("Olvidar el aparato"),
    });
    if (ok) await run("forget", () => syncForget(peer.id));
  };

  const commitName = () => {
    const next = (draft ?? "").trim();
    setDraft(null);
    if (status && next && next !== status.name) void run("name", () => syncSetName(next));
  };

  return (
    <div className="sync-backdrop" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className="sync-dialog" role="dialog" aria-modal="true" aria-label={t("Sincronización")}>
        <div className="sync-head">
          <h3>{t("Sincronización")}</h3>
          <button type="button" className="sync-close" onClick={onClose} aria-label={t("Cerrar")}>
            <X size={16} />
          </button>
        </div>
        <p className="sync-note">
          {t(
            "Sincroniza tus notas, tareas y calendario entre tus propios aparatos (por ejemplo, el ordenador y el móvil) por la red local y sin servidores. Los dos tienen que estar en la misma red Wi-Fi y con la app abierta.",
          )}
        </p>
        {error && (
          <p className="sync-error" role="alert">
            {error}
          </p>
        )}
        {notice.length > 0 && (
          <div className="sync-notice" role="status">
            {notice.map((line) => (
              <p key={line}>{line}</p>
            ))}
          </div>
        )}
        {status && (
          <>
            <label className="sync-row">
              <input
                type="checkbox"
                checked={status.enabled}
                onChange={(e) => void toggle(e.target.checked)}
              />
              {t("Activar la sincronización")}
            </label>
            {status.enabled && (
              <>
                <label className="sync-row sync-field">
                  {t("Nombre de este aparato")}
                  <input
                    type="text"
                    value={draft ?? status.name}
                    maxLength={64}
                    onChange={(e) => setDraft(e.target.value)}
                    onBlur={commitName}
                    onKeyDown={(e) => e.key === "Enter" && e.currentTarget.blur()}
                  />
                </label>

                {firewallNeeded && (
                  <div className="sync-firewall" role="note">
                    <p className="sync-note">
                      {t(
                        "El cortafuegos de Windows puede estar impidiendo que otros aparatos (por ejemplo, el móvil) lleguen a este ordenador. Permítelo una vez: Windows te pedirá permiso.",
                      )}
                    </p>
                    <div className="sync-actions">
                      <button
                        type="button"
                        disabled={busy !== null}
                        onClick={() => void allowFirewall()}
                      >
                        {t("Permitir en el cortafuegos")}
                      </button>
                    </div>
                  </div>
                )}

                {!lanAllowed && (
                  <div className="sync-firewall" role="note">
                    <p className="sync-note">
                      {t(
                        "Android necesita tu permiso para que la app hable con otros aparatos de tu red local (por ejemplo, el ordenador). Sin él, la sincronización no los encuentra. Si el sistema ya no lo pregunta, actívalo en los ajustes de la app (Permisos).",
                      )}
                    </p>
                    <div className="sync-actions">
                      <button type="button" onClick={askLocalNetwork}>
                        {t("Dar permiso")}
                      </button>
                    </div>
                  </div>
                )}

                <h4>{t("Emparejar con otro aparato")}</h4>
                <p className="sync-note">
                  {t(
                    "En uno de los dos pulsa «Mostrar un código»; en el otro, escanea el QR (en el móvil) o escribe el código. El código vale 2 minutos y un solo uso.",
                  )}
                </p>
                {code ? (
                  <div className="sync-code">
                    <QrCode text={code} label={t("Código QR de emparejamiento")} />
                    <textarea
                      ref={codeRef}
                      readOnly
                      rows={4}
                      value={code}
                      aria-label={t("Código de emparejamiento")}
                      onFocus={(e) => e.currentTarget.select()}
                    />
                    <div className="sync-actions">
                      <button type="button" onClick={() => void copy()}>
                        {t("Copiar el código")}
                      </button>
                      <button type="button" onClick={() => void cancelOffer()}>
                        {t("Cancelar")}
                      </button>
                    </div>
                  </div>
                ) : (
                  <div className="sync-actions">
                    <button type="button" disabled={busy !== null} onClick={() => void offer()}>
                      {t("Mostrar un código")}
                    </button>
                  </div>
                )}
                {isMobile && (
                  <div className="sync-actions">
                    <button type="button" disabled={busy !== null} onClick={() => void scan()}>
                      <ScanLine size={14} />
                      {t("Escanear el QR del otro aparato")}
                    </button>
                  </div>
                )}
                <div className="sync-row sync-field">
                  <input
                    type="text"
                    value={typed}
                    readOnly={busy === "pair"}
                    placeholder={t("Código del otro aparato")}
                    aria-label={t("Código del otro aparato")}
                    autoCapitalize="off"
                    autoCorrect="off"
                    spellCheck={false}
                    onChange={(e) => setTyped(e.target.value)}
                    onKeyDown={(e) => e.key === "Enter" && typed.trim() && void pair()}
                  />
                  <button
                    type="button"
                    disabled={busy !== null || !typed.trim()}
                    onClick={() => void pair()}
                  >
                    {busy === "pair" ? t("Emparejando…") : t("Emparejar")}
                  </button>
                </div>

                <h4>{t("Aparatos emparejados")}</h4>
                {status.peers.length === 0 && (
                  <p className="sync-none">{t("Todavía no hay ninguno.")}</p>
                )}
                <ul className="sync-list">
                  {status.peers.map((peer) => (
                    <li key={peer.id}>
                      <span className="sync-text">
                        <span className="sync-title">{peer.name}</span>
                        <span className="sync-meta">
                          {peer.lastSync
                            ? t("Última sincronización: {when}", { when: when(peer.lastSync) })
                            : t("Nunca se ha sincronizado")}
                        </span>
                        {!peer.canStart && (
                          <span className="sync-meta">
                            {t(
                              "Este aparato no sabe dónde está el otro: empieza la sincronización desde el otro.",
                            )}
                          </span>
                        )}
                      </span>
                      <button
                        type="button"
                        disabled={busy !== null || !peer.canStart}
                        onClick={() => void sync(peer)}
                      >
                        {busy === `sync:${peer.id}` ? t("Sincronizando…") : t("Sincronizar ahora")}
                      </button>
                      <button
                        type="button"
                        className="sync-forget"
                        disabled={busy !== null}
                        onClick={() => void forget(peer)}
                      >
                        {t("Olvidar")}
                      </button>
                    </li>
                  ))}
                </ul>
                <p className="sync-note">
                  {t(
                    "Un aparato emparejado recibe todo lo que hay en esta app: empareja solo aparatos tuyos.",
                  )}
                  {isMobile &&
                    " " +
                      t("En el móvil, deja la app abierta y en primer plano mientras sincroniza.")}
                </p>
              </>
            )}
          </>
        )}
      </div>
      {scanning &&
        createPortal(
          <div
            className="sync-scan"
            role="dialog"
            aria-label={t("Escanear el QR del otro aparato")}
          >
            <p>{t("Apunta la cámara al QR que muestra el otro aparato.")}</p>
            <button type="button" onClick={() => void cancelScan().catch(() => undefined)}>
              {t("Cancelar")}
            </button>
          </div>,
          document.body,
        )}
    </div>
  );
}
