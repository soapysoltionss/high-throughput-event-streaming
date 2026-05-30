// API base — in prod this is the producer container; in dev use localhost
export const API_BASE = import.meta.env.VITE_API_URL ?? "http://localhost:8000";
export const CLICKHOUSE_BASE = import.meta.env.VITE_CH_URL ?? "http://localhost:8123";

export type PipelineStats = {
  kafka_producer: { delivered: number; errors: number };
  timestamp: string;
  leaderboard: { user_id: string; score: number }[];
  trending_videos: { video_id: string; score: number }[];
  active_session_count: number;
};

export type ClickhouseStats = {
  event_breakdown: { event_type: string; cnt: number }[];
  events_per_minute: { minute: string; cnt: number }[];
  total_events: { total: number }[];
  country_breakdown: { country_code: string; cnt: number }[];
};

export type KafkaTopic = {
  topic: string;
  messages: number;
};

export async function fetchPipelineStats(): Promise<PipelineStats> {
  const res = await fetch(`${API_BASE}/stats/pipeline`);
  return res.json();
}

export async function fetchClickhouseStats(): Promise<ClickhouseStats> {
  const res = await fetch(`${API_BASE}/stats/clickhouse`);
  return res.json();
}

export async function triggerSimulate(numEvents: number): Promise<void> {
  await fetch(`${API_BASE}/simulate/load`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ num_events: numEvents, num_users: 500, num_videos: 2000 }),
  });
}
