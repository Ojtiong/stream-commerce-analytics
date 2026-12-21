interface ActivityData {
  window_start: string;
  window_end: string;
  sessions: number;
  product_views: number;
  add_to_carts: number;
  checkouts: number;
  orders: number;
}

interface ActivityPanelProps {
  data: ActivityData[];
}

function ActivityPanel({ data }: ActivityPanelProps) {
  const totals = data.reduce(
    (acc, window) => ({
      sessions: acc.sessions + window.sessions,
      product_views: acc.product_views + window.product_views,
      add_to_carts: acc.add_to_carts + window.add_to_carts,
      checkouts: acc.checkouts + window.checkouts,
      orders: acc.orders + window.orders,
    }),
    {
      sessions: 0,
      product_views: 0,
      add_to_carts: 0,
      checkouts: 0,
      orders: 0,
    }
  );

  const metrics = [
    {
      label: "Sessions Started",
      value: totals.sessions,
    },
    {
      label: "Product Views",
      value: totals.product_views,
    },
    {
      label: "Cart Additions",
      value: totals.add_to_carts,
    },
    {
      label: "Checkouts",
      value: totals.checkouts,
    },
    {
      label: "Orders",
      value: totals.orders,
      highlight: true,
    },
  ];

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900 p-6">
      <div className="mb-6">
        <h2 className="text-lg font-semibold text-white">
          Activity
        </h2>

        <p className="mt-1 text-sm text-slate-400">
          Event totals across event-time windows
        </p>
      </div>

      <div className="grid grid-cols-2 gap-4">
        {metrics.map((metric) => (
          <div
            key={metric.label}
            className={`rounded-lg bg-slate-950/50 p-4 ${
              metric.label === "Orders"
                ? "col-span-2"
                : ""
            }`}
          >
            <p className="text-sm text-slate-400">
              {metric.label}
            </p>

            <p className="mt-2 text-2xl font-semibold text-white">
              {metric.value.toLocaleString()}
            </p>
          </div>
        ))}
      </div>
    </div>
  );
}

export default ActivityPanel;