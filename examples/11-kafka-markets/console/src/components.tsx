import type { ReactNode } from "react";
import type { ConfigValue, Loaded } from "./types.ts";

export function Status<T>({ state, children }: { state: Loaded<T>; children: (data: T) => ReactNode }) {
  if (state.error) return <div className="error">Error: {state.error}</div>;
  if (!state.data) return <div className="muted">Loading…</div>;
  return <>{children(state.data)}</>;
}

export function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label className="field">
      <span>{label}</span>
      {children}
    </label>
  );
}

export function Badge({ kind, children }: { kind: "ok" | "warn" | "bad" | "info"; children: ReactNode }) {
  return <span className={`badge ${kind}`}>{children}</span>;
}

export function Configs({ entries, filter }: { entries: ConfigValue[]; filter: string }) {
  const shown = entries.filter((e) => e.name.includes(filter));
  return (
    <table className="configs">
      <thead>
        <tr>
          <th>Name</th>
          <th>Value</th>
          <th>Source</th>
        </tr>
      </thead>
      <tbody>
        {shown.map((e) => (
          <tr key={e.name} className={e.is_default ? "muted" : ""}>
            <td className="mono">{e.name}</td>
            <td className="mono">{e.is_sensitive ? "(sensitive)" : (e.value ?? "null")}</td>
            <td>{e.source}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
