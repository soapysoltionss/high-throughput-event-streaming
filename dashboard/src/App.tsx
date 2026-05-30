import { useState } from "react";
import {
  AreaChart, Area, BarChart, Bar, XAxis, YAxis, Tooltip,
  ResponsiveContainer, Cell, PieChart, Pie,
} from "recharts";
import { Activity, Zap, Database, Users, TrendingUp, RefreshCw, Play } from "lucide-react";
import { fetchPipelineStats, fetchClickhouseStats, triggerSimulate } from "./api";
import { usePolling } from "./usePolling";
import "./App.css";

const COLORS = ["#6366f1","#22d3ee","#f59e0b","#34d399","#f87171","#a78bfa","#fb923c","#38bdf8"];

function fmt(n: number | undefined) {
  return n === undefined ? "—" : n.toLocaleString();
}
function timeLabel(iso: string) {
  const d = new Date(iso);
  return `${String(d.getHours()).padStart(2,"0")}:${String(d.getMinutes()).padStart(2,"0")}`;
}

function StatCard({ icon, label, value, sub, color = "#6366f1" }: {
  icon: React.ReactNode; label: string; value: string | number; sub?: string; color?: string;
}) {
  return (
    <div className="stat-card">
      <div className="stat-icon" style={{ background: `${color}22`, color }}>{icon}</div>
      <div>
        <div className="stat-label">{label}</div>
        <div className="stat-value">{value}</div>
        {sub && <div className="stat-sub">{sub}</div>}
      </div>
    </div>
  );
}

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <div className="section">
      <h2 className="section-title">{title}</h2>
      {children}
    </div>
  );
}

export default function App() {
  const { data: pipeline, loading: pLoad } = usePolling(fetchPipelineStats, 3000);
  const { data: ch, loading: chLoad } = usePolling(fetchClickhouseStats, 5000);
  const [simulating, setSimulating] = useState(false);
  const [simCount, setSimCount] = useState(1000);

  const totalEvents = ch?.total_events?.[0]?.total ?? 0;
  const eventsPerMin = ch?.events_per_minute ?? [];
  const eventBreakdown = ch?.event_breakdown ?? [];
  const countries = ch?.country_breakdown ?? [];
  const leaderboard = pipeline?.leaderboard ?? [];
  const trending = pipeline?.trending_videos ?? [];

  const handleSimulate = async () => {
    setSimulating(true);
    await triggerSimulate(simCount);
    setTimeout(() => setSimulating(false), 2000);
  };

  return (
    <div className="app">
      <header className="header">
        <div className="header-left">
          <Zap size={28} color="#6366f1" />
          <div>
            <h1>Event Streaming Pipeline</h1>
            <span className="header-sub">Real-time analytics · TikTok-scale architecture</span>
          </div>
        </div>
        <div className="header-right">
          <div className="live-badge"><span className="live-dot" />LIVE</div>
          <div className="simulate-box">
            <input type="number" value={simCount} min={100} max={50000} step={500}
              onChange={(e) => setSimCount(Number(e.target.value))} className="sim-input" />
            <button className="sim-btn" onClick={handleSimulate} disabled={simulating}>
              {simulating ? <RefreshCw size={14} className="spin" /> : <Play size={14} />}
              {simulating ? "Sending…" : "Simulate Load"}
            </button>
          </div>
        </div>
      </header>

      <main className="main">
        <div className="kpi-row">
          <StatCard icon={<Database size={20}/>} label="Total Events Stored" value={fmt(totalEvents)} sub="in ClickHouse" color="#6366f1"/>
          <StatCard icon={<Users size={20}/>} label="Active Sessions" value={fmt(pipeline?.active_session_count)} sub="in Redis cache" color="#22d3ee"/>
          <StatCard icon={<TrendingUp size={20}/>} label="Trending Videos" value={fmt(trending.length)} sub="tracked in Redis" color="#f59e0b"/>
          <StatCard icon={<Activity size={20}/>} label="Kafka Errors" value={fmt(pipeline?.kafka_producer?.errors)}
            sub="producer errors" color={pipeline?.kafka_producer?.errors ? "#f87171" : "#34d399"}/>
        </div>

        <Section title="📈 Events per Minute (last 30 min)">
          {chLoad ? <div className="loading">Loading…</div>
          : eventsPerMin.length === 0 ? <div className="empty">No data yet — click Simulate Load!</div>
          : (
            <ResponsiveContainer width="100%" height={220}>
              <AreaChart data={eventsPerMin} margin={{top:5,right:20,left:0,bottom:5}}>
                <defs>
                  <linearGradient id="grad" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="5%" stopColor="#6366f1" stopOpacity={0.4}/>
                    <stop offset="95%" stopColor="#6366f1" stopOpacity={0}/>
                  </linearGradient>
                </defs>
                <XAxis dataKey="minute" tickFormatter={timeLabel} tick={{fill:"#64748b",fontSize:11}}/>
                <YAxis tick={{fill:"#64748b",fontSize:11}}/>
                <Tooltip contentStyle={{background:"#1e293b",border:"1px solid #334155",borderRadius:8}} labelFormatter={(v: unknown) => timeLabel(String(v))}/>
                <Area type="monotone" dataKey="cnt" stroke="#6366f1" fill="url(#grad)" strokeWidth={2} name="Events"/>
              </AreaChart>
            </ResponsiveContainer>
          )}
        </Section>

        <div className="two-col">
          <Section title="🎯 Event Type Breakdown">
            {chLoad ? <div className="loading">Loading…</div>
            : eventBreakdown.length === 0 ? <div className="empty">No events yet</div>
            : (
              <ResponsiveContainer width="100%" height={240}>
                <PieChart>
                  <Pie data={eventBreakdown} dataKey="cnt" nameKey="event_type" cx="50%" cy="50%" outerRadius={90}
                    label={(props) => `${(props as unknown as {event_type:string;percent:number}).event_type} ${(((props as unknown as {percent:number}).percent)||0)*100|0}%`}
                    labelLine={false}>
                    {eventBreakdown.map((_: unknown, i: number) => <Cell key={i} fill={COLORS[i%COLORS.length]}/>)}
                  </Pie>
                  <Tooltip contentStyle={{background:"#1e293b",border:"1px solid #334155",borderRadius:8}}/>
                </PieChart>
              </ResponsiveContainer>
            )}
          </Section>

          <Section title="🌍 Top Countries">
            {chLoad ? <div className="loading">Loading…</div>
            : countries.length === 0 ? <div className="empty">No data yet</div>
            : (
              <ResponsiveContainer width="100%" height={240}>
                <BarChart data={countries} layout="vertical" margin={{left:10,right:20}}>
                  <XAxis type="number" tick={{fill:"#64748b",fontSize:11}}/>
                  <YAxis type="category" dataKey="country_code" tick={{fill:"#94a3b8",fontSize:12}} width={32}/>
                  <Tooltip contentStyle={{background:"#1e293b",border:"1px solid #334155",borderRadius:8}}/>
                  <Bar dataKey="cnt" radius={[0,4,4,0]} name="Events">
                    {countries.map((_: unknown, i: number) => <Cell key={i} fill={COLORS[i%COLORS.length]}/>)}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            )}
          </Section>
        </div>

        <div className="two-col">
          <Section title="🏆 Active Users Leaderboard">
            {pLoad ? <div className="loading">Loading…</div>
            : leaderboard.length === 0 ? <div className="empty">No active users yet</div>
            : (
              <div className="leaderboard">
                {leaderboard.map((u: {user_id: string; score: number}, i: number) => (
                  <div key={u.user_id} className="lb-row">
                    <span className={`lb-rank rank-${i+1}`}>#{i+1}</span>
                    <span className="lb-user">{u.user_id}</span>
                    <div className="lb-bar-wrap">
                      <div className="lb-bar" style={{width:`${(u.score/(leaderboard[0]?.score||1))*100}%`, background:COLORS[i%COLORS.length]}}/>
                    </div>
                    <span className="lb-score">{u.score}</span>
                  </div>
                ))}
              </div>
            )}
          </Section>

          <Section title="🔥 Trending Videos (Redis)">
            {pLoad ? <div className="loading">Loading…</div>
            : trending.length === 0 ? <div className="empty">No trending videos yet</div>
            : (
              <div className="leaderboard">
                {trending.map((v: {video_id: string; score: number}, i: number) => (
                  <div key={v.video_id} className="lb-row">
                    <span className={`lb-rank rank-${i+1}`}>#{i+1}</span>
                    <span className="lb-user">{v.video_id}</span>
                    <div className="lb-bar-wrap">
                      <div className="lb-bar" style={{width:`${(v.score/(trending[0]?.score||1))*100}%`, background:COLORS[(i+4)%COLORS.length]}}/>
                    </div>
                    <span className="lb-score">{v.score.toFixed(1)}</span>
                  </div>
                ))}
              </div>
            )}
          </Section>
        </div>

        <Section title="⚙️ Service Links">
          <div className="services">
            {[
              {name:"Kafka UI",port:"8080",url:"http://localhost:8080",icon:"🖥"},
              {name:"Flink",port:"8082",url:"http://localhost:8082",icon:"🌊"},
              {name:"Producer API",port:"8000",url:"http://localhost:8000/docs",icon:"🚀"},
              {name:"ClickHouse",port:"8123",url:"http://localhost:8123/play",icon:"🗄"},
              {name:"Prometheus",port:"9090",url:"http://localhost:9090",icon:"📊"},
              {name:"Grafana",port:"3001",url:"http://localhost:3001",icon:"📈"},
            ].map((svc) => (
              <a key={svc.name} href={svc.url} target="_blank" rel="noreferrer" className="svc-card">
                <span className="svc-icon">{svc.icon}</span>
                <span className="svc-name">{svc.name}</span>
                <span className="svc-port">:{svc.port}</span>
                <span className="svc-dot"/>
              </a>
            ))}
          </div>
        </Section>
      </main>
    </div>
  );
}
