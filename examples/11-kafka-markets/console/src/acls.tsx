import type { AclEntry, AclsView, SchemaView } from "./api.ts";
import { Badge, Status } from "./components.tsx";
import { useApi } from "./hooks.ts";

export function AclTable({ entries, showUser = true }: { entries: AclEntry[]; showUser?: boolean }) {
  if (entries.length === 0) return <p className="muted">No ACL rules (super users still have access).</p>;
  return (
    <table className="compact">
      <thead>
        <tr>
          {showUser && <th>KafkaUser (principal)</th>}
          <th>Resource</th>
          <th>Pattern</th>
          <th>Operations</th>
          <th>Host</th>
          <th>Effect</th>
        </tr>
      </thead>
      <tbody>
        {entries.map((a, i) => (
          <tr key={`${a.user}/${a.resource_type}/${a.name}/${i}`}>
            {showUser && <td className="mono">{a.user}</td>}
            <td className="mono">
              {a.resource_type}
              {a.resource_type === "cluster" ? "" : `: ${a.name}`}
            </td>
            <td>{a.pattern}</td>
            <td>{a.operations.join(", ")}</td>
            <td className="mono">{a.host}</td>
            <td>{a.effect === "deny" ? <Badge kind="bad">deny</Badge> : "allow"}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function Acls() {
  const state = useApi<AclsView>("/acls");
  return (
    <Status state={state}>
      {(v) => (
        <>
          <h1>ACLs</h1>
          <p className="muted">
            Read-only, from the <span className="mono">KafkaUser</span> resources (Strimzi <b>simple</b>{" "}
            authorization). A principal is the Keycloak client id in the token (<span className="mono">azp</span>), so
            each KafkaUser holds rules but no credential. Kafka denies anything no rule allows.
          </p>
          <h2>Super users</h2>
          <p className="muted">They bypass every ACL.</p>
          <ul>
            {v.super_users.length === 0 ? <li className="muted">none</li> : v.super_users.map((u) => <li key={u} className="mono">{u}</li>)}
          </ul>
          {v.users.map((u) => (
            <section key={u.name}>
              <h2 className="mono">
                {u.name} {u.ready ? <Badge kind="ok">Ready</Badge> : <Badge kind="warn">not ready</Badge>}
              </h2>
              <AclTable entries={u.acls} showUser={false} />
              <p className="small">
                Quotas:{" "}
                {u.quotas === null || Object.keys(u.quotas).length === 0 ? (
                  <span className="muted">none (the client may use the brokers' full bandwidth)</span>
                ) : (
                  Object.entries(u.quotas).map(([k, v]) => (
                    <span key={k} className="mono">
                      {k}={v}{" "}
                    </span>
                  ))
                )}
              </p>
            </section>
          ))}
        </>
      )}
    </Status>
  );
}

export function Schema({ name }: { name: string }) {
  const state = useApi<SchemaView>(`/schemas/${encodeURIComponent(name)}`);
  return (
    <Status state={state}>
      {(s) => (
        <>
          <h1>
            Schema <span className="mono">{s.name}</span>
          </h1>
          <p className="muted">
            JSON Schema 2020-12 from Git, as compiled into the components that validate with it. Records name it in their{" "}
            <span className="mono">ce_dataschema</span> header: <a href={s.url}>{s.url}</a>
          </p>
          <pre className="yaml">{JSON.stringify(s.schema, null, 2)}</pre>
        </>
      )}
    </Status>
  );
}
