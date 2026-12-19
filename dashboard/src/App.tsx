import { useEffect, useState } from "react";
import RevenueChart from "./components/RevenueChart";
import ConversionFunnel from "./components/ConversionFunnel";
import ActivityPanel from "./components/ActivityPanel";

interface Overview {
  total_revenue: number;
  total_orders: number;
  average_order_value: number;
  purchase_conversion_rate: number;
}

interface MetricCardProps {
  label: string;
  value: string;
  description: string;
}

interface RevenuePoint {
  window_start: string;
  window_end: string;
  revenue: number;
  order_count: number;
}

interface ConversionData {
  sessions: number;
  viewed: number;
  added_to_cart: number;
  checked_out: number;
  purchased: number;

  conversion_rates: {
    viewed: number;
    added_to_cart: number;
    checked_out: number;
    purchased: number;
  };
}

interface ActivityData {
  window_start: string;
  window_end: string;
  sessions: number;
  product_views: number;
  add_to_carts: number;
  checkouts: number;
  orders: number;
}

function MetricCard({
  label,
  value,
  description,
}: MetricCardProps) {
  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900 p-6">
      <p className="text-sm font-medium text-slate-400">
        {label}
      </p>

      <p className="mt-2 text-3xl font-semibold text-white">
        {value}
      </p>

      <p className="mt-2 text-sm text-slate-500">
        {description}
      </p>
    </div>
  );
}

function App() {
  const [isLive, setIsLive] = useState(false);

  const [overview, setOverview] =
    useState<Overview | null>(null);

  const [revenue, setRevenue] = 
    useState<RevenuePoint[]>([]);

  const [error, setError] =
    useState<string | null>(null);

  const [conversion, setConversion] =
    useState<ConversionData | null>(null);
  
  const [activity, setActivity] =
    useState<ActivityData[]>([]);
  
  const fetchAnalytics = async () => {
    try {
      const [
        overviewResponse,
        revenueResponse,
        conversionResponse,
        activityResponse,
      ] = await Promise.all([
        fetch("http://localhost:8000/analytics/overview"),
        fetch("http://localhost:8000/analytics/revenue"),
        fetch("http://localhost:8000/analytics/conversion"),
        fetch("http://localhost:8000/analytics/activity"),
      ]);

      if (
        !overviewResponse.ok ||
        !revenueResponse.ok ||
        !conversionResponse.ok ||
        !activityResponse.ok
      ) {
        throw new Error("Failed to fetch analytics");
      }

      const [
        overviewData,
        revenueData,
        conversionData,
        activityData,
      ] = await Promise.all([
        overviewResponse.json(),
        revenueResponse.json(),
        conversionResponse.json(),
        activityResponse.json(),
      ]);

      setOverview(overviewData);
      setRevenue(revenueData);
      setConversion(conversionData);
      setActivity(activityData);

      setIsLive(true);
      setError(null);
    } catch (err) {
      if (err instanceof Error) {
        setError(err.message);
      }
      setIsLive(false);
    }
  };

  useEffect(() => {
    fetchAnalytics();

    const interval = setInterval(
      fetchAnalytics,
      5000
    );

    return () => clearInterval(interval);
  }, []);

  if (!overview) {
    return (
      <div className="p-10 text-slate-400">
        Loading analytics...
      </div>
    );
  }

  return (
    <main className="min-h-screen bg-slate-950 text-white">

      <div className="mx-auto max-w-7xl px-6 py-10">

        <header className="mb-10 flex items-center justify-between">

          <div>
            <h1 className="text-3xl font-bold tracking-tight">
              Stream Commerce
            </h1>

            <p className="mt-2 text-slate-400">
              Real-time e-commerce analytics
            </p>
          </div>

          <div
            className={`flex items-center gap-2 text-sm ${
              isLive
                ? "text-emerald-400"
                : "text-red-400"
            }`}
          >
            <span
              className={`h-2 w-2 rounded-full ${
                isLive
                  ? "bg-emerald-400"
                  : "bg-red-400"
              }`}
            />

            {isLive ? "Live" : "Offline"}
          </div>

        </header>

        {error && (
          <div className="mb-6 rounded-lg border border-red-900/50 bg-red-950/30 px-4 py-3 text-sm text-red-400">
            Unable to refresh analytics. Showing the latest available data.
          </div>
        )}

        <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">

          <MetricCard
            label="Total Revenue"
            value={`$${overview.total_revenue.toLocaleString(
              undefined,
              {
                minimumFractionDigits: 2,
                maximumFractionDigits: 2,
              }
            )}`}
            description="Processed revenue"
          />

          <MetricCard
            label="Total Orders"
            value={overview.total_orders.toLocaleString()}
            description="Completed orders"
          />

          <MetricCard
            label="Average Order Value"
            value={`$${overview.average_order_value.toFixed(2)}`}
            description="Revenue per order"
          />

          <MetricCard
            label="Purchase Conversion"
            value={`${overview.purchase_conversion_rate.toFixed(2)}%`}
            description="Sessions converted"
          />

        </section>

        <section className="mt-6">
          <RevenueChart data={revenue} />
        </section>

        <section className="mt-6 grid gap-6 lg:grid-cols-2">
          {conversion && (
            <ConversionFunnel data={conversion} />
          )}

          <ActivityPanel data={activity} />
        </section>

      </div>

    </main>
  );
}

export default App;