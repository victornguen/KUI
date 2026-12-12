const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });

/** Messages per second, e.g. "12.5/s". */
export const formatRate = (value: number) => `${number.format(value)}/s`;

const whole = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 });

/** Counts such as lag are whole numbers, chart ticks included. */
export const formatCount = (value: number) => whole.format(value);
