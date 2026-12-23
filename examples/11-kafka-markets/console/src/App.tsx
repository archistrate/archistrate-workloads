import type { User } from "./api.ts";
import { Acls, Schema } from "./acls.tsx";
import { AUDIT_TOPIC, MeContext } from "./admin.tsx";
import { ClickHouse } from "./clickhouse.tsx";
import { Status } from "./components.tsx";
import { Group, Groups } from "./groups.tsx";
import { useApi } from "./hooks.ts";
import { Lab } from "./lab.tsx";
import { Lake } from "./lake.tsx";
import { Messages, Tail } from "./messages.tsx";
import { Broker, Overview, Partition, Topic, Topics } from "./pages.tsx";
import { href, useLocation } from "./router.ts";

function Page({ route, query }: { route: string[]; query: URLSearchParams }) {
  const [a, b, c, d] = route;
  if (a === "brokers" && b !== undefined) return <Broker id={b} />;
  if (a === "topics" && b !== undefined && c === "partitions" && d !== undefined) return <Partition topic={b} id={d} />;
  if (a === "topics" && b !== undefined && c === "messages") return <Messages topic={b} query={query} />;
  if (a === "topics" && b !== undefined && c === "tail") return <Tail key={b} topic={b} query={query} />;
  if (a === "topics" && b !== undefined) return <Topic name={b} />;
  if (a === "topics") return <Topics />;
  if (a === "groups" && b !== undefined) return <Group id={b} />;
  if (a === "groups") return <Groups />;
  if (a === "acls") return <Acls />;
  if (a === "schemas" && b !== undefined) return <Schema name={b} />;
  if (a === "lab") return <Lab />;
  if (a === "lake") return <Lake query={query} />;
  if (a === "clickhouse") return <ClickHouse />;
  return <Overview />;
}

export function App() {
  const { path: route, query } = useLocation();
  const me = useApi<User>("/me");
  const area = route[0] === "lab" ? "lab" : "cluster";
  const sub = (name: string, label: string) => (
    <a className={route[0] === name ? "active sub" : "sub"} href={href(name)}>
      {label}
    </a>
  );
  return (
    <>
      <header>
        <span className="brand">Kafka lab console</span>
        <nav>
          <a className={area === "cluster" ? "active" : ""} href={href()}>
            Cluster
          </a>
          {sub("topics", "Topics")}
          {sub("groups", "Groups")}
          {sub("acls", "ACLs")}
          {sub("lake", "Lake")}
          {me.data?.clickhouse && sub("clickhouse", "ClickHouse")}
          <a className="sub" href={href("topics", AUDIT_TOPIC, "messages")}>
            Audit
          </a>
          <a className={area === "lab" ? "active" : ""} href={href("lab")}>
            Lab
          </a>
        </nav>
        <span className="user">
          {me.data && (
            <>
              {me.data.username} · {me.data.admin ? "kafka-admin" : "kafka-viewer"} ·{" "}
              <a href="/oauth2/sign_out">sign out</a>
            </>
          )}
        </span>
      </header>
      <main>
        <Status state={me}>
          {(user) => (
            <MeContext.Provider value={user}>
              <Page route={route} query={query} />
            </MeContext.Provider>
          )}
        </Status>
      </main>
    </>
  );
}
