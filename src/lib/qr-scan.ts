// Reading a QR code with the phone's camera (the barcode-scanner plugin: phones only, so it is loaded only when asked).
import { t } from "./i18n.ts";

/** The text of the first QR code the camera sees; `null` if the person cancelled. The page must be see-through (`html.scanning`). */
export async function scanQr(): Promise<string | null> {
  const scanner = await import("@tauri-apps/plugin-barcode-scanner");
  if ((await scanner.requestPermissions()) !== "granted")
    throw new Error(
      t(
        "Sin permiso para usar la cámara. Puedes dárselo en los ajustes del móvil o escribir el código.",
      ),
    );
  try {
    return (await scanner.scan({ windowed: true, formats: [scanner.Format.QRCode] })).content;
  } catch (e) {
    if (String(e).includes("cancelled")) return null;
    throw e;
  }
}

export async function cancelScan(): Promise<void> {
  await (await import("@tauri-apps/plugin-barcode-scanner")).cancel();
}
