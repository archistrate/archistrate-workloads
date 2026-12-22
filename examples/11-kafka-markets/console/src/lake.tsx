// The lake (K.4a, DESIGN §5, §7.1): what lake-sink wrote to S3, read through the
// BFF with the console's read-only web identity. Coverage shows, per partition,
// the offset ranges the objects hold next to the sink's committed offsets: a
// correct lake has no gaps, no overlapping batches and nothing committed that
// it doesn't hold. Objects open as a Parquet preview (schema, metadata, rows).
// K.5a adds the Spark bars stream's Iceberg tables, read from Polaris as the
// console's own principal (a reader on lakehouse.ex11_markets only).
import type { IcebergView, LakeCoverage, LakeListing, OffsetRange, ParquetPreview } from "./api.ts";
import { Badge, Status } from "./components.tsx";
import { bytes, num } from "./format.ts";
import { useApi } from "./hooks.ts";
import { hrefQuery, queryString } from "./router.ts";

const TRADES = "ex11.markets.trades.v1";
const TOPICS = [TRADES, "ex11.markets.quotes.v1"];

function ranges(rs: OffsetRange[]): string {
  return rs.map((r) => (r.first === r.last ? `${r.first}` : `${r.first}–${r.last}`)).join(", ");
}

function Coverage({ topic }: { topic: string }) {
  const cov = useApi<LakeCoverage>(`/lake/coverage${queryString({ topic })}`, 10000);
  return (
    <section>
      <h2>
        Coverage of <span className="mono">{topic}</span>{" "}
        {TOPICS.filter((t) => t !== topic).map((t) => (
          <a key={t} className="small" href={hrefQuery(["lake"], { topic: t })}>
            (show {t})
          </a>
        ))}
      </h2>
      <Status state={cov}>
        {(c) => (
          <>
            <p>
              {c.clean ? <Badge kind="ok">clean</Badge> : <Badge kind="bad">gaps, overlaps or loss</Badge>} {num(c.objects)}{" "}
              objects, {bytes(c.bytes)} in <span className="mono">s3://{c.bucket}/raw/{c.topic}/</span>
              {c.truncated && <Badge kind="warn">listing truncated</Badge>}. Committed offsets of group{" "}
              <span className="mono">{c.group}</span>.
            </p>
            <table>
              <thead>
                <tr>
                  <th>Partition</th>
                  <th>Batches</th>
                  <th>Objects</th>
                  <th>Size</th>
                  <th>Lake covers</th>
                  <th>Committed</th>
                  <th>Log</th>
                  <th>Gaps</th>
                  <th>Overlaps</th>
                  <th title="Offsets the group committed that no object holds: loss">Committed, not in the lake</th>
                </tr>
              </thead>
              <tbody>
                {c.partitions.map((p) => (
                  <tr key={p.partition}>
                    <td>{p.partition}</td>
                    <td>{num(p.batches)}</td>
                    <td>{num(p.objects)}</td>
                    <td>{bytes(p.bytes)}</td>
                    <td className="mono">{p.first === null ? "–" : `${p.first}–${p.last}`}</td>
                    <td className="mono">{p.committed ?? "–"}</td>
                    <td className="mono">
                      {p.log_start}–{p.log_end}
                    </td>
                    <td className={p.gaps.length > 0 ? "error mono" : "mono"}>{p.gaps.length > 0 ? ranges(p.gaps) : "none"}</td>
                    <td className={p.overlaps.length > 0 ? "error mono" : "mono"}>
                      {p.overlaps.length > 0 ? p.overlaps.map(([a, b]) => `${ranges([a])} × ${ranges([b])}`).join(", ") : "none"}
                    </td>
                    <td className={p.committed_not_in_lake > 0 ? "error" : ""}>{num(p.committed_not_in_lake)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="muted small">
              The open batch of each partition (from the committed offset to the log end) is not in the lake yet: it closes at
              the first record of the next rotation window or offset block, never on wall-clock time, so a replay rebuilds the
              same objects.
            </p>
          </>
        )}
      </Status>
    </section>
  );
}

function Browser({ prefix, token }: { prefix: string; token: string | null }) {
  const listing = useApi<LakeListing>(`/lake${queryString({ prefix, token })}`);
  const parts = prefix.split("/").filter((p) => p.length > 0);
  return (
    <section>
      <h2>Objects</h2>
      <p className="mono">
        <a href={hrefQuery(["lake"], { prefix: "" })}>bucket</a>
        {parts.map((p, i) => (
          <span key={i}>
            {" / "}
            <a href={hrefQuery(["lake"], { prefix: `${parts.slice(0, i + 1).join("/")}/` })}>{p}</a>
          </span>
        ))}
      </p>
      <Status state={listing}>
        {(l) => (
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>Partition</th>
                <th>Offsets</th>
                <th>Size</th>
                <th>Modified</th>
              </tr>
            </thead>
            <tbody>
              {l.prefixes.map((p) => (
                <tr key={p}>
                  <td className="mono" colSpan={5}>
                    <a href={hrefQuery(["lake"], { prefix: p })}>{p.slice(l.prefix.length)}</a>
                  </td>
                </tr>
              ))}
              {l.objects.map((o) => (
                <tr key={o.key}>
                  <td className="mono">
                    <a href={hrefQuery(["lake"], { key: o.key })}>{o.key.slice(l.prefix.length)}</a>
                  </td>
                  <td>{o.partition ?? "–"}</td>
                  <td className="mono">{o.first === null ? "–" : `${o.first}–${o.last}`}</td>
                  <td>{bytes(o.size)}</td>
                  <td className="small">{o.last_modified ?? "–"}</td>
                </tr>
              ))}
              {l.prefixes.length === 0 && l.objects.length === 0 && (
                <tr>
                  <td colSpan={5} className="muted">
                    empty
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        )}
      </Status>
      {listing.data?.next_token && <a href={hrefQuery(["lake"], { prefix, token: listing.data.next_token })}>next page →</a>}
    </section>
  );
}

function cell(v: unknown): string {
  if (v === null || v === undefined) return "null";
  return typeof v === "object" ? JSON.stringify(v) : String(v);
}

function ObjectView({ objectKey }: { objectKey: string }) {
  const p = useApi<ParquetPreview>(`/lake/object${queryString({ key: objectKey })}`);
  const dir = objectKey.slice(0, objectKey.lastIndexOf("/") + 1);
  return (
    <>
      <h1>
        Object <span className="mono small">{objectKey}</span>
      </h1>
      <p>
        <a href={hrefQuery(["lake"], { prefix: dir })}>← {dir}</a>
      </p>
      <Status state={p}>
        {(o) => (
          <>
            <dl className="facts">
              <dt>Rows</dt>
              <dd>
                {num(o.rows)} in {o.row_groups} row group{o.row_groups === 1 ? "" : "s"}
              </dd>
              <dt>Size</dt>
              <dd>
                {bytes(o.size)} ({num(o.rows > 0 ? o.size / o.rows : null, 1)} B/row), {o.compression ?? "–"}
              </dd>
              {o.name && (
                <>
                  <dt>Batch</dt>
                  <dd className="mono">
                    {o.name.topic}/{o.name.partition} offsets {o.name.first}–{o.name.last}, simulated {o.name.sim_date} hour{" "}
                    {o.name.hour}
                  </dd>
                </>
              )}
              <dt>Written by</dt>
              <dd className="mono">{o.created_by ?? "–"}</dd>
              <dt>Modified</dt>
              <dd>{o.last_modified ?? "–"}</dd>
            </dl>
            <h2>Key-value metadata</h2>
            <dl className="facts">
              {Object.entries(o.metadata).map(([k, v]) => (
                <div key={k}>
                  <dt className="mono">{k}</dt>
                  <dd className="mono">{v ?? "null"}</dd>
                </div>
              ))}
            </dl>
            <h2>Columns</h2>
            <table>
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Physical</th>
                  <th>Logical</th>
                </tr>
              </thead>
              <tbody>
                {o.columns.map((c) => (
                  <tr key={c.name}>
                    <td className="mono">{c.name}</td>
                    <td className="mono">{c.physical}</td>
                    <td className="mono small">{c.logical ?? "–"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <h2>First {o.preview.length} rows</h2>
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    {o.columns.map((c) => (
                      <th key={c.name}>{c.name}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {o.preview.map((r, i) => (
                    <tr key={i}>
                      {o.columns.map((c) => (
                        <td key={c.name} className="mono small nowrap">
                          {cell(r[c.name])}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        )}
      </Status>
    </>
  );
}

// Iceberg snapshot summaries hold counts as strings.
function count(v: string | undefined): string {
  return v === undefined ? "–" : num(Number(v));
}

function Iceberg() {
  const v = useApi<IcebergView>("/lake/iceberg", 15000);
  return (
    <section>
      <h2>Iceberg (Polaris)</h2>
      <Status state={v}>
        {(d) => (
          <>
            <p className="muted small">
              Catalog <span className="mono">{d.catalog}</span>, namespace <span className="mono">{d.namespace}</span>, read
              as <span className="mono">{d.principal ?? "the console"}</span> (metadata only). The Spark bars stream
              writes here; start it in the <a href="#/lab">Lab</a>.
            </p>
            {!d.exists && <p className="muted">The namespace doesn't exist (deploy.sh creates it).</p>}
            {d.exists && d.tables.length === 0 && <p className="muted">No tables yet: the bars stream creates bars_1m at its first start.</p>}
            {d.tables.map((t) => (
              <div key={t.name}>
                <h3 className="mono">
                  {d.namespace}.{t.name}
                </h3>
                <p className="small">
                  <span className="mono">{t.location}</span> · format v{t.format_version} · partitioned by{" "}
                  {(t.partitioning ?? []).map((p) => `${p.transform}(${p.name})`).join(", ") || "nothing"} ·{" "}
                  {t.snapshot_count} snapshots · columns {(t.schema ?? []).map((f) => f.name).join(", ")}
                </p>
                <table>
                  <thead>
                    <tr>
                      <th>Snapshot</th>
                      <th>Committed</th>
                      <th>Operation</th>
                      <th>Added rows</th>
                      <th>Total rows</th>
                      <th title="Iceberg's streaming writer records the query and epoch: a replayed epoch is skipped (exactly-once)">Query / epoch</th>
                    </tr>
                  </thead>
                  <tbody>
                    {t.snapshots.map((sn) => (
                      <tr key={sn.snapshot_id}>
                        <td className="mono small">{sn.snapshot_id}</td>
                        <td className="mono small">{new Date(sn.timestamp_ms).toISOString()}</td>
                        <td>{sn.summary.operation ?? "–"}</td>
                        <td>{count(sn.summary["added-records"])}</td>
                        <td>{count(sn.summary["total-records"])}</td>
                        <td className="mono small">
                          {sn.summary["spark.sql.streaming.queryId"]
                            ? `${sn.summary["spark.sql.streaming.queryId"].slice(0, 8)}… / ${sn.summary["spark.sql.streaming.epochId"] ?? "?"}`
                            : "–"}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ))}
          </>
        )}
      </Status>
    </section>
  );
}

export function Lake({ query }: { query: URLSearchParams }) {
  const key = query.get("key");
  if (key) return <ObjectView objectKey={key} />;
  const topic = query.get("topic") ?? TRADES;
  return (
    <>
      <h1>Lake</h1>
      <p className="muted">
        lake-sink's Parquet files in RustFS: one object per batch and simulated hour, named{" "}
        <span className="mono">&lt;partition&gt;-&lt;first&gt;-&lt;last&gt;.parquet</span>. The sink commits an offset only
        after its batch is uploaded, so a crash replays and overwrites the same objects. Its controls are in the{" "}
        <a href="#/lab">Lab</a>.
      </p>
      <Coverage topic={topic} />
      <Browser prefix={query.get("prefix") ?? `raw/${topic}/`} token={query.get("token")} />
      <Iceberg />
    </>
  );
}
