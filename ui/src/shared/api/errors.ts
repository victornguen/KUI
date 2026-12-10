export class ApiError extends Error {
  public constructor(
    message: string,
    public readonly status: number,
    options?: ErrorOptions
  ) {
    super(message, options);
    this.name = 'ApiError';
  }
}

export class NetworkError extends Error {
  public constructor(options?: ErrorOptions) {
    super('Backend is unreachable. Try again later.', options);
    this.name = 'NetworkError';
  }
}
