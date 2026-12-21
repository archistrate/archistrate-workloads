export function bytes(n: number | null | undefined): string {
  if (n === null || n === undefined) return "–";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

export function num(n: number | null | undefined, digits = 0): string {
  if (n === null || n === undefined) return "–";
  return n.toLocaleString(undefined, { maximumFractionDigits: digits });
}

export function duration(ms: string | null): string {
  if (ms === null) return "–";
  const v = Number(ms);
  if (!Number.isFinite(v) || v < 0) return ms === "-1" ? "∞" : ms;
  const h = v / 3_600_000;
  return h >= 24 ? `${num(h / 24, 1)} d` : `${num(h, 1)} h`;
}

export function retentionBytes(b: string | null): string {
  if (b === null) return "–";
  return b === "-1" ? "∞" : bytes(Number(b));
}
