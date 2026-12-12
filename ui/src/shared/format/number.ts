const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });

/** Messages per second, e.g. "12.5/s". */
export const formatRate = (value: number) => `${number.format(value)}/s`;

export const formatCount = (value: number) => number.format(value);
