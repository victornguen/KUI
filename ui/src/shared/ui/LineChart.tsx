import { theme } from 'antd';
import { useEffect, useId, useRef, useState } from 'react';

interface LineChartProps {
  /** Milliseconds since the epoch, one per value. */
  times: number[];
  values: number[];
  /** Formats a value for the axis and the tooltip. */
  format: (value: number) => string;
  height?: number;
  ariaLabel: string;
}

const PAD = { top: 12, right: 12, bottom: 22, left: 56 };

/** The element's width in pixels, so the chart draws at 1:1 and text stays its size. */
function useWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(640);
  useEffect(() => {
    const element = ref.current;
    if (!element || typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry && entry.contentRect.width > 0) setWidth(Math.round(entry.contentRect.width));
    });
    observer.observe(element);
    return () => {
      observer.disconnect();
    };
  }, []);
  return [ref, width] as const;
}

function timeLabel(ms: number): string {
  return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

/** One series over time: a 2px line over a light area, recessive grid, crosshair and tooltip on hover. */
export function LineChart({ times, values, format, height = 180, ariaLabel }: LineChartProps) {
  const { token } = theme.useToken();
  const gradient = useId();
  const [hover, setHover] = useState<number | null>(null);
  const [ref, width] = useWidth();
  if (values.length < 2) return <div ref={ref} />;

  const top = Math.max(...values, 0) * 1.1 || 1;
  const plotWidth = width - PAD.left - PAD.right;
  const plotHeight = height - PAD.top - PAD.bottom;
  const x = (index: number) => PAD.left + (index / (values.length - 1)) * plotWidth;
  const y = (value: number) => PAD.top + plotHeight - (value / top) * plotHeight;
  const line = values.map((value, index) => `${x(index).toFixed(1)},${y(value).toFixed(1)}`).join(' ');
  const area = `${x(0).toFixed(1)},${y(0).toFixed(1)} ${line} ${x(values.length - 1).toFixed(1)},${y(0).toFixed(1)}`;
  const grid = [0, 0.5, 1].map((share) => share * top);

  const onMove = (event: React.MouseEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const at = ((event.clientX - box.left) / box.width) * width;
    const index = Math.round(((at - PAD.left) / plotWidth) * (values.length - 1));
    setHover(Math.min(values.length - 1, Math.max(0, index)));
  };

  return (
    <div ref={ref} style={{ position: 'relative' }}>
      <svg
        role="img"
        aria-label={ariaLabel}
        viewBox={`0 0 ${String(width)} ${String(height)}`}
        width={width}
        height={height}
        onMouseMove={onMove}
        onMouseLeave={() => {
          setHover(null);
        }}
        style={{ display: 'block', overflow: 'visible' }}
      >
        <defs>
          <linearGradient id={gradient} x1="0" x2="0" y1="0" y2="1">
            <stop offset="0%" stopColor={token.colorPrimary} stopOpacity={0.18} />
            <stop offset="100%" stopColor={token.colorPrimary} stopOpacity={0.02} />
          </linearGradient>
        </defs>
        {grid.map((value) => (
          <g key={value}>
            <line
              x1={PAD.left}
              x2={width - PAD.right}
              y1={y(value)}
              y2={y(value)}
              stroke={token.colorBorderSecondary}
              strokeWidth={1}
            />
            <text x={PAD.left - 8} y={y(value) + 4} textAnchor="end" fontSize={11} fill={token.colorTextTertiary}>
              {format(value)}
            </text>
          </g>
        ))}
        <text x={PAD.left} y={height - 4} fontSize={11} fill={token.colorTextTertiary}>
          {timeLabel(times[0] ?? 0)}
        </text>
        <text x={width - PAD.right} y={height - 4} textAnchor="end" fontSize={11} fill={token.colorTextTertiary}>
          {timeLabel(times[times.length - 1] ?? 0)}
        </text>
        <polygon points={area} fill={`url(#${gradient})`} />
        <polyline
          points={line}
          fill="none"
          stroke={token.colorPrimary}
          strokeWidth={2}
          strokeLinejoin="round"
          strokeLinecap="round"
        />
        {hover !== null && (
          <g>
            <line
              x1={x(hover)}
              x2={x(hover)}
              y1={PAD.top}
              y2={PAD.top + plotHeight}
              stroke={token.colorTextQuaternary}
              strokeWidth={1}
            />
            <circle
              cx={x(hover)}
              cy={y(values[hover] ?? 0)}
              r={4}
              fill={token.colorPrimary}
              stroke={token.colorBgContainer}
              strokeWidth={2}
            />
          </g>
        )}
      </svg>
      {hover !== null && (
        <div
          role="tooltip"
          style={{
            position: 'absolute',
            top: 0,
            left: `${String((x(hover) / width) * 100)}%`,
            transform: x(hover) > width / 2 ? 'translateX(calc(-100% - 8px))' : 'translateX(8px)',
            background: token.colorBgElevated,
            boxShadow: token.boxShadowSecondary,
            borderRadius: token.borderRadius,
            padding: '4px 8px',
            fontSize: 12,
            pointerEvents: 'none',
            whiteSpace: 'nowrap',
          }}
        >
          <div style={{ color: token.colorTextSecondary }}>{timeLabel(times[hover] ?? 0)}</div>
          <div style={{ color: token.colorText, fontWeight: 600 }}>{format(values[hover] ?? 0)}</div>
        </div>
      )}
    </div>
  );
}

/** A tiny trend line for table cells; the value next to it carries the number. */
export function Sparkline({ values, ariaLabel }: { values: number[]; ariaLabel: string }) {
  const { token } = theme.useToken();
  if (values.length < 2) return null;
  const width = 96;
  const height = 24;
  const top = Math.max(...values, 0) || 1;
  const points = values
    .map(
      (value, index) =>
        `${((index / (values.length - 1)) * width).toFixed(1)},${(height - 2 - (value / top) * (height - 4)).toFixed(1)}`
    )
    .join(' ');
  return (
    <svg role="img" aria-label={ariaLabel} width={width} height={height} style={{ display: 'block' }}>
      <polyline points={points} fill="none" stroke={token.colorPrimary} strokeWidth={2} strokeLinejoin="round" />
    </svg>
  );
}
