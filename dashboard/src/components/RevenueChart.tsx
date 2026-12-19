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

interface RevenueChartProps {
  data: RevenuePoint[];
}

function RevenueChart({ data }: RevenueChartProps) {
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
      <div className="mb-6">
        <h2 className="text-lg font-semibold text-white">
          Revenue
        </h2>

        <p className="mt-1 text-sm text-slate-400">
          Revenue by processing window
        </p>
      </div>

      <div className="h-80">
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
      </div>
    </div>
  );
}

export default RevenueChart;