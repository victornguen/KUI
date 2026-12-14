import { useQuery } from '@tanstack/react-query';

import { fetchAddons } from '../api/kafka-api';

/** Addons that show on a cluster (all of them without one); those without a cluster list show everywhere. */
export function useAddons(cluster?: string) {
  const addons = useQuery({ queryKey: ['addons'], queryFn: fetchAddons, staleTime: Infinity });
  return (addons.data ?? []).filter(
    (addon) => cluster === undefined || addon.clusters.length === 0 || addon.clusters.includes(cluster)
  );
}
