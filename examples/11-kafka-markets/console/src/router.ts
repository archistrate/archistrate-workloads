import { useEffect, useState } from "react";

// Hash routes (#/topics/x?partition=0): the BFF serves index.html for every
// path, but hash routes keep reloads and deep links independent of that fallback.
export interface Location {
  path: string[];
  query: URLSearchParams;
}

function parse(): Location {
  const raw = window.location.hash.replace(/^#\/?/, "");
  const q = raw.indexOf("?");
  const path = (q < 0 ? raw : raw.slice(0, q))
    .split("/")
    .filter((s) => s.length > 0)
    .map(decodeURIComponent);
  return { path, query: new URLSearchParams(q < 0 ? "" : raw.slice(q + 1)) };
}

export function useLocation(): Location {
  const [location, setLocation] = useState(parse);
  useEffect(() => {
    const onChange = () => setLocation(parse());
    window.addEventListener("hashchange", onChange);
    return () => window.removeEventListener("hashchange", onChange);
  }, []);
  return location;
}

export type Query = Record<string, string | number | null | undefined>;

// Query parameters without empty values, in a stable order.
export function queryString(query: Query): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) {
    if (v !== null && v !== undefined && String(v) !== "") q.set(k, String(v));
  }
  const s = q.toString();
  return s ? `?${s}` : "";
}

export function href(...parts: (string | number)[]): string {
  return "#/" + parts.map((p) => encodeURIComponent(String(p))).join("/");
}

export function hrefQuery(parts: (string | number)[], query: Query): string {
  return href(...parts) + queryString(query);
}
