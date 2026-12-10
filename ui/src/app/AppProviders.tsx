import { Refine } from '@refinedev/core';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { App, ConfigProvider } from 'antd';
import { type PropsWithChildren, useState } from 'react';

import { dataProvider } from './refine/providers';

const THEME = { cssVar: true };

function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: 1, staleTime: 30_000 },
      mutations: { retry: false },
    },
  });
}

/** The router is not included: the entry point creates it, tests use MemoryRouter. */
export function AppProviders({ children }: PropsWithChildren) {
  const [queryClient] = useState(createQueryClient);

  return (
    <ConfigProvider theme={THEME}>
      <App>
        <QueryClientProvider client={queryClient}>
          <Refine
            dataProvider={dataProvider}
            options={{ disableTelemetry: true, reactQuery: { clientConfig: queryClient } }}
          >
            {children}
          </Refine>
        </QueryClientProvider>
      </App>
    </ConfigProvider>
  );
}
