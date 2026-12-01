import { useMemo } from "react";
import qrcode from "qrcode-generator";

/**
 * `text` as a QR code, drawn as one SVG path (no image, nothing to load, nothing for the CSP to allow). A scanner needs
 * dark on light with a clear border, whatever the theme is: the colours are not the theme's.
 */
export function QrCode({ text, label }: { text: string; label: string }) {
  const { count, path } = useMemo(() => {
    const qr = qrcode(0, "M"); // the smallest version that fits, medium error correction
    qr.addData(text);
    qr.make();
    const n = qr.getModuleCount();
    let d = "";
    for (let r = 0; r < n; r++)
      for (let c = 0; c < n; c++) if (qr.isDark(r, c)) d += `M${c} ${r}h1v1h-1z`;
    return { count: n, path: d };
  }, [text]);
  const border = 4;
  const side = count + 2 * border;
  return (
    <svg
      className="sync-qr"
      viewBox={`${-border} ${-border} ${side} ${side}`}
      role="img"
      aria-label={label}
      shapeRendering="crispEdges"
    >
      <rect x={-border} y={-border} width={side} height={side} className="sync-qr-light" />
      <path d={path} className="sync-qr-dark" />
    </svg>
  );
}
