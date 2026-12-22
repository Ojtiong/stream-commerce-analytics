import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

interface RevenuePoint {
  window_start: string;
  window_end: string;
  revenue: number;
  order_count: number;
}

type RevenueRange = "5m" | "15m" | "1h" | "all";

interface RevenueChartProps {
  data: RevenuePoint[];
  range: RevenueRange;
  onRangeChange: (range: RevenueRange) => void;
}

function RevenueChart({ data, range, onRangeChange }: RevenueChartProps) {
  const formattedData = data.map((point) => {
    const date = new Date(point.window_start);

    return {
      ...point,

      time: date.toLocaleTimeString([], {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hour12: false,
      }),

      fullTime: date.toLocaleString(),
    };
  });

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900 p-6">
      <div className="mb-6 flex items-start justify-between gap-4">
      <div>
        <h2 className="text-lg font-semibold text-white">
          Revenue
        </h2>

        <p className="mt-1 text-sm text-slate-400">
          Revenue by event-time window
        </p>
      </div>

      <div className="flex rounded-lg bg-slate-950/50 p-1">
        {(
          [
            ["5m", "5m"],
            ["15m", "15m"],
            ["1h", "1h"],
            ["all", "All"],
          ] as [RevenueRange, string][]
        ).map(([value, label]) => (
          <button
            key={value}
            type="button"
            onClick={() => onRangeChange(value)}
            aria-pressed={range === value}
            className={`rounded-md px-3 py-1.5 text-sm font-medium transition-colors ${
              range === value
                ? "bg-slate-800 text-emerald-400"
                : "text-slate-400 hover:text-slate-200"
            }`}
          >
            {label}
          </button>
        ))}
      </div>
    </div>

      <div className="h-80">
        {data.length === 0 ? (
          <div className="flex h-full flex-col items-center justify-center rounded-lg border border-dashed border-slate-800 bg-slate-950/20">
            <div className="mb-3 flex h-10 w-10 items-center justify-center rounded-full bg-slate-800/60">
              <svg
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="1.5"
                className="h-5 w-5 text-slate-400"
                aria-hidden="true"
              >
                <path
                  strokeLinecap="round"
                  strokeLinejoin="round"
                  d="M3 17l5-5 4 4 8-8"
                />
              </svg>
            </div>

            <p className="text-sm font-medium text-slate-300">
              No revenue activity
            </p>

            <p className="mt-1 text-sm text-slate-500">
              No orders were recorded in the selected time range.
            </p>
          </div>
        ) : (
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={formattedData}>
              <CartesianGrid
                strokeDasharray="3 3"
                stroke="#1e293b"
              />

              <XAxis
                dataKey="time"
                stroke="#64748b"
                tick={{ fontSize: 12 }}
                minTickGap={40}
              />

              <YAxis
                stroke="#64748b"
                tick={{ fontSize: 12 }}
                tickFormatter={(value) => `$${value}`}
              />

              <Tooltip
                labelFormatter={(_, payload) => {
                  if (!payload?.length) {
                    return "";
                  }

                  return payload[0].payload.fullTime;
                }}
                formatter={(value) => [
                  `$${Number(value).toFixed(2)}`,
                  "Revenue",
                ]}
                contentStyle={{
                  backgroundColor: "#0f172a",
                  border: "1px solid #334155",
                  borderRadius: "8px",
                  color: "#f8fafc",
                }}
                labelStyle={{
                  color: "#94a3b8",
                }}
                itemStyle={{
                  color: "#34d399",
                }}
                cursor={{
                  stroke: "#475569",
                  strokeDasharray: "4 4",
                }}
              />

              <Line
                type="monotone"
                dataKey="revenue"
                stroke="#34d399"
                strokeWidth={2}
                dot={false}
              />
            </LineChart>
          </ResponsiveContainer>
        )}
      </div>
    </div>
  );
}

export default RevenueChart;