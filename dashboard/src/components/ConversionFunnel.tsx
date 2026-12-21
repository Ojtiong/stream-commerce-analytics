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

interface ConversionFunnelProps {
  data: ConversionData;
}

function ConversionFunnel({
  data,
}: ConversionFunnelProps) {
  const stages = [
    {
      label: "Sessions",
      value: data.sessions,
      percentage: data.sessions > 0 ? 100 : 0,
    },
    {
      label: "Viewed Product",
      value: data.viewed,
      percentage: data.conversion_rates.viewed,
    },
    {
      label: "Added to Cart",
      value: data.added_to_cart,
      percentage: data.conversion_rates.added_to_cart,
    },
    {
      label: "Checkout",
      value: data.checked_out,
      percentage: data.conversion_rates.checked_out,
    },
    {
      label: "Purchased",
      value: data.purchased,
      percentage: data.conversion_rates.purchased,
    },
  ];

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900 p-6">

      <div className="mb-6">
        <h2 className="text-lg font-semibold text-white">
          Conversion Funnel
        </h2>

        <p className="mt-1 text-sm text-slate-400">
          Session progression through purchase
        </p>
      </div>

      <div className="space-y-5">
        {stages.map((stage) => (
          <div key={stage.label}>

            <div className="mb-2 flex items-center justify-between">
              <div>
                <span className="text-sm font-medium text-slate-200">
                  {stage.label}
                </span>

                <span className="ml-2 text-sm text-slate-500">
                  {stage.value}
                </span>
              </div>

              <span className="text-sm text-slate-400">
                {stage.percentage.toFixed(1)}%
              </span>
            </div>

            <div className="h-2 overflow-hidden rounded-full bg-slate-800">
              <div
                className="h-full rounded-full bg-emerald-400"
                  style={{
                    width: `${Math.min(
                      Math.max(stage.percentage, 0),
                      100
                    )}%`,
                  }}
              />
            </div>

          </div>
        ))}
      </div>

    </div>
  );
}

export default ConversionFunnel;